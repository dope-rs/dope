use crate::{
    conn::{self, id, life::status::phase::Close, scope},
    errors,
    runtime::mux::{self, auth, router::State},
    stream,
};
use o3::{
    base::cell::region::Identity,
    depot::{self, queue::links},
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
        self.root.table.registry.entries.state()[mux::APPLICATION_QUEUE]
            .first()
            .is_some()
    }

    fn application<'view>(
        &'view mut self,
        index: links::Index,
        brand: Identity<'view>,
    ) -> (&'view mut C, scope::Access<'view, 'd, DOMAIN, B>) {
        // SAFETY: each caller holds an admitted live, nonclosing row throughout this borrow.
        let slot = unsafe {
            self.root
                .table
                .registry
                .entries
                .get_unchecked_mut(index.get())
                .value
                .project_mut()
        };
        let app = unsafe { &mut *slot.connection.as_mut_slice().as_mut_ptr() };
        (app, scope::Access::new(&mut slot.conn, brand))
    }

    pub fn run<R>(
        mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        op: impl for<'view> FnOnce(
            Result<(&'view mut C, scope::Access<'view, 'd, DOMAIN, B>), errors::Access>,
        ) -> R,
    ) -> R {
        let index = match self.root.select(handle) {
            Ok(index) => index,
            Err(error) => return op(Err(error)),
        };
        Identity::scope_mut(&mut self, |brand, set| {
            let result = op(Ok(set.application(index, brand.reborrow())));
            set.root
                .table
                .settle(&mut set.root.binding, index, set.now, None);
            result
        })
    }

    pub fn try_datagram(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        data: Vec<u8>,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let index = match self.root.select(handle) {
            Ok(index) => index,
            Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                return Err(errors::SendFailure::Closed(data));
            }
        };
        let result = {
            let storage = &mut unsafe {
                self.root
                    .table
                    .registry
                    .entries
                    .get_unchecked_mut(index.get())
            }
            .value;
            let slot = unsafe { storage.project_mut() };
            conn::Packets::new(&mut slot.conn).queue(data)
        };
        self.root
            .table
            .settle(&mut self.root.binding, index, self.now, None);
        result
    }

    pub fn try_close(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<(), errors::Access> {
        let index = self.root.select(handle)?;
        {
            let storage = &mut unsafe {
                self.root
                    .table
                    .registry
                    .entries
                    .get_unchecked_mut(index.get())
            }
            .value;
            let slot = unsafe { storage.project_mut() };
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
        }
        self.root
            .table
            .settle(&mut self.root.binding, index, self.now, None);
        Ok(())
    }

    pub fn next<R>(
        mut self,
        op: impl for<'view> FnOnce(
            id::Handle<A::Identity, DOMAIN>,
            &'view mut C,
            scope::Access<'view, 'd, DOMAIN, B>,
        ) -> R,
    ) -> Option<R> {
        let index = self.root.table.registry.entries.state()[mux::APPLICATION_QUEUE].first()?;
        let handle = {
            let storage =
                &unsafe { self.root.table.registry.entries.get_unchecked(index.get()) }.value;
            let slot = unsafe { storage.project() };
            if slot.conn.view().output().lifecycle.state.is_closing() {
                return None;
            }
            self.root
                .binding
                .domain
                .handle(index.position(), storage.metadata().get())
        };
        Some(Identity::scope_mut(&mut self, |brand, set| {
            // SAFETY: Brand admission preserves the exclusive application-head selection.
            unsafe {
                depot::raw::Hooks::<{ mux::APPLICATION_QUEUE }>::chain_pop(
                    &set.root.table.registry,
                    &set.root.table.registry.entries.state()[mux::APPLICATION_QUEUE],
                    index,
                )
                .idle();
            }
            set.root
                .table
                .registry
                .sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
            set.root
                .table
                .registry
                .sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
            let (app, conn) = set.application(index, brand.reborrow());
            let result = op(handle, app, conn);
            set.root
                .table
                .settle(&mut set.root.binding, index, set.now, None);
            result
        }))
    }
}
