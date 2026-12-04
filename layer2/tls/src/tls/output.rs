use crate::tls::{Buffered, Cursor};
use dope::core::io::transfer;
use dope::manifold::network::wire::send;
use o3::{
    buffer::{pool, write::consume},
    mem::{Lease, Return, slot},
};

pub struct Storage<'d> {
    pub(super) buffer: Option<Cursor<'d>>,
}

#[repr(transparent)]
pub(super) struct Vacant<'a, 'd>(&'a mut Storage<'d>);

impl<'d> Return for Vacant<'_, 'd> {
    type Item = Cursor<'d>;

    fn return_item(self, cursor: Self::Item) {
        let _ = self.restore(cursor);
    }
}

impl<'d> Vacant<'_, 'd> {
    pub(super) fn restore(self, cursor: Cursor<'d>) -> send::Availability {
        if cursor.is_empty() {
            send::Availability::Released
        } else {
            self.0.buffer = Some(cursor);
            send::Availability::Unchanged
        }
    }
}

impl<'d> Storage<'d> {
    pub(super) fn reserve(&mut self, pool: &'d pool::Pool) -> Option<Buffered<'_, 'd>> {
        let cursor = self.buffer.take().or_else(|| pool.view())?;
        Some(Lease::open(Vacant(self), cursor))
    }

    pub(super) fn try_buffer(&mut self, pool: &'d pool::Pool) -> Option<&mut Cursor<'d>> {
        if self.buffer.is_none() {
            self.buffer = pool.view();
        }
        self.buffer.as_mut()
    }

    pub(super) fn free_empty(&mut self) -> send::Availability {
        if self.buffer.as_ref().is_some_and(pool::Cursor::is_empty) {
            self.buffer = None;
            send::Availability::Released
        } else {
            send::Availability::Unchanged
        }
    }
}

impl send::Consume for Storage<'_> {
    fn consume_max(&mut self, max: transfer::Len) {
        if let Some(cursor) = self.buffer.as_mut() {
            consume::Consume::consume_max(cursor, max.into_raw());
        }
    }
}
impl send::Store for Storage<'_> {
    fn as_slice(&self) -> &[u8] {
        self.buffer.as_ref().map_or(&[], AsRef::as_ref)
    }
    fn release(storage: slot::Occupied<'_, Self>) -> send::Availability {
        if storage.buffer.is_some() {
            send::Availability::Released
        } else {
            send::Availability::Unchanged
        }
    }
}
