use crate::tls::{Buffered, Cursor, SendPool};
use dope::core::io::transfer;
use dope::manifold::network::wire::send;
use o3::{
    buffer::bytes::bounded::Value,
    mem::{self, Lease, Return, slot},
};
use std::ops::ControlFlow;

#[derive(Default)]
pub struct Storage<'d> {
    pub(in crate::tls) buffer: mem::raw::Storage<Cursor<'d>>,
}

#[repr(transparent)]
pub(in crate::tls) struct Vacant<'a, 'd>(slot::Vacant<'a, Cursor<'d>, (), slot::Tagged>);

impl<'d> Return for Vacant<'_, 'd> {
    type Item = Cursor<'d>;

    fn return_item(self, cursor: Self::Item) {
        let _ = self.restore(cursor);
    }
}

impl<'d> Vacant<'_, 'd> {
    pub(in crate::tls) fn restore(self, cursor: Cursor<'d>) -> send::Availability {
        if cursor.is_empty() {
            send::Availability::Released
        } else {
            self.0.insert(cursor);
            send::Availability::Unchanged
        }
    }
}

impl<'d> Storage<'d> {
    pub(in crate::tls) fn reserve(&mut self, pool: &'d SendPool) -> Option<Buffered<'_, 'd>> {
        let (cursor, vacant) = match self.buffer.entry() {
            ControlFlow::Break(live) => live.take(),
            ControlFlow::Continue(slot) => (pool.view()?, slot),
        };
        Some(Lease::open(Vacant(vacant), cursor))
    }

    pub(in crate::tls) fn try_buffer(&mut self, pool: &'d SendPool) -> Option<&mut Cursor<'d>> {
        let live = match self.buffer.entry() {
            ControlFlow::Break(live) => live,
            ControlFlow::Continue(slot) => slot.insert(pool.view()?),
        };
        Some(live.into_mut())
    }

    pub(in crate::tls) fn free_empty(&mut self) -> send::Availability {
        if let Some(live) = self.buffer.occupied()
            && live.get().is_empty()
        {
            live.clear();
            send::Availability::Released
        } else {
            send::Availability::Unchanged
        }
    }
}

impl send::Consume for Storage<'_> {}

impl send::Store for Storage<'_> {
    fn view(&self) -> transfer::View<'_> {
        match self.buffer.get() {
            Some(cursor) => transfer::View::from_prefix(Value::from(cursor)),
            None => transfer::View::prefix(&[]),
        }
    }

    fn output(&mut self) -> Option<transfer::View<'_, true>> {
        let live = self.buffer.occupied()?;
        match Cursor::chunk(live) {
            Ok(chunk) => Some(transfer::View::from_chunk(chunk)),
            Err(empty) => {
                empty.clear();
                None
            }
        }
    }

    fn try_advance(
        &mut self,
        sent: transfer::Len,
        limit: transfer::Len,
    ) -> Result<(), send::Excess> {
        match self.buffer.get_mut() {
            Some(cursor) => cursor
                .try_advance(sent.into_raw())
                .map_err(|_error| send::Excess),
            None => send::Store::try_advance(&mut (), sent, limit),
        }
    }

    fn release(storage: slot::Occupied<'_, Self>) -> send::Availability {
        if storage.buffer.get().is_some() {
            send::Availability::Released
        } else {
            send::Availability::Unchanged
        }
    }
}
