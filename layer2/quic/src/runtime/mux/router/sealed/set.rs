use crate::{
    conn::{self, id, life::status::phase::Close, scope, wire::path::local::routes},
    errors,
    runtime::mux::{self, auth, router::State},
    stream,
};
use std::time;

pub struct Set<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) root: &'a mut State<'d, A, C, DOMAIN, B>,
    pub(crate) now: time::Instant,
}

impl<'a, 'd, A, C, const DOMAIN: u8, B> Set<'a, 'd, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub fn new(root: &'a mut State<'d, A, C, DOMAIN, B>, now: time::Instant) -> Self {
        Self { root, now }
    }

    pub fn has_ready(&self) -> bool {
        !self.root.table.entries.state()[mux::APPLICATION_QUEUE].is_empty()
    }

    pub fn run<R>(
        self,
        handle: id::Handle<A::Identity, DOMAIN>,
        op: impl for<'view> FnOnce(
            Result<(&'view mut C, scope::Access<'view, 'd, DOMAIN, B>), errors::Access>,
        ) -> R,
    ) -> R {
        let (mut row, registry, binding) = match routes::Table::select(self.root, handle) {
            Ok(row) => row,
            Err(error) => return op(Err(error)),
        };
        let slot = row.get_mut();
        let Some(app) = slot.connection.as_mut() else {
            return op(Err(errors::Access::Closed));
        };
        let result = slot.conn.scoped(app, |conn, app| op(Ok((app, conn))));
        registry.settle(binding, &mut row, self.now, None);
        result
    }

    pub fn try_datagram(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        data: Vec<u8>,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let (mut row, registry, binding) = match routes::Table::select(self.root, handle) {
            Ok(row) => row,
            Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                return Err(errors::SendFailure::Closed(data));
            }
        };
        let result = conn::Packets::new(&mut row.get_mut().conn).queue(data);
        registry.settle(binding, &mut row, self.now, None);
        result
    }

    pub fn try_close(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<(), errors::Access> {
        let (mut row, registry, binding) = routes::Table::select(self.root, handle)?;
        let slot = row.get_mut();
        if slot
            .conn
            .queue_close(Close::LocalApplication {
                error_code: errors::Code::ZERO,
                reason: Vec::new(),
            })
            .is_break()
        {
            slot.conn.mark(conn::Effects::LIFECYCLE);
        }
        registry.settle(binding, &mut row, self.now, None);
        Ok(())
    }

    pub fn run_next<R>(
        self,
        op: impl for<'view> FnOnce(
            id::Handle<A::Identity, DOMAIN>,
            &'view mut C,
            scope::Access<'view, 'd, DOMAIN, B>,
        ) -> R,
    ) -> Option<R> {
        let (handle, mut row) = routes::Table::pop::<{ mux::APPLICATION_QUEUE }>(
            &mut self.root.table.entries,
            &self.root.binding,
        )?;
        row.sync::<{ mux::STREAM_QUEUE }>(false);
        row.sync::<{ mux::DATAGRAM_QUEUE }>(false);
        let slot = row.get_mut();
        let result = slot
            .connection
            .as_mut()
            .map(|app| slot.conn.scoped(app, |conn, app| op(handle, app, conn)));
        self.root
            .table
            .registry
            .settle(&mut self.root.binding, &mut row, self.now, None);
        result
    }
}
