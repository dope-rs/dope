use crate::tls::{Buffered, Cursor, SendPool};
use dope::core::io::transfer;
use dope::manifold::network::wire::send;
use o3::{
    buffer::bytes,
    mem::{Lease, Return, slot},
};
use std::{num::NonZero, ptr};

#[derive(Default)]
pub struct Storage<'d> {
    pub(in crate::tls) buffer: Option<Cursor<'d>>,
}

#[repr(transparent)]
pub(in crate::tls) struct Vacant<'a, 'd>(&'a mut Storage<'d>);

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
            self.0.buffer = Some(cursor);
            send::Availability::Unchanged
        }
    }
}

impl<'d> Storage<'d> {
    pub(in crate::tls) fn reserve(&mut self, pool: &'d SendPool) -> Option<Buffered<'_, 'd>> {
        let cursor = self.buffer.take().or_else(|| pool.view())?;
        Some(Lease::open(Vacant(self), cursor))
    }

    pub(in crate::tls) fn try_buffer(&mut self, pool: &'d SendPool) -> Option<&mut Cursor<'d>> {
        if self.buffer.is_none() {
            self.buffer = pool.view();
        }
        self.buffer.as_mut()
    }

    pub(in crate::tls) fn free_empty(&mut self) -> send::Availability {
        if self.buffer.as_ref().is_some_and(Cursor::is_empty) {
            self.buffer = None;
            send::Availability::Released
        } else {
            send::Availability::Unchanged
        }
    }
}

impl send::Consume for Storage<'_> {}

impl send::Store for Storage<'_> {
    fn view(&self) -> transfer::View<'_> {
        match &self.buffer {
            Some(cursor) => transfer::View::from_prefix(bytes::Prefix::from_cursor(cursor)),
            None => transfer::View::prefix(&[]),
        }
    }

    fn output(&mut self) -> Option<transfer::View<'_, true>> {
        let store = ptr::from_mut(self);
        // SAFETY: this method exclusively borrows the store that owns the cursor.
        let cursor = unsafe { &mut *store }.buffer.as_mut()?;
        let Some(left) = NonZero::new(cursor.len()) else {
            // SAFETY: the cursor borrow has ended and there is no returned view.
            unsafe { (*store).buffer = None };
            return None;
        };
        // SAFETY: the original cursor retains exactly this initialized extent.
        Some(unsafe { super::advance(cursor, 0, left) })
    }

    fn consume(done: send::Complete<'_, Self>) -> &mut Self {
        let (store, sent, left) = done.into_parts();
        if let Some(cursor) = store.buffer.as_mut() {
            if let Some(left) = left {
                // SAFETY: the completion admits this unchanged cursor's exact extent.
                unsafe { super::advance(cursor, sent.into_raw(), left.widen()) };
            } else {
                cursor.clear();
            }
        }
        store
    }

    fn release(storage: slot::Occupied<'_, Self>) -> send::Availability {
        if storage.buffer.is_some() {
            send::Availability::Released
        } else {
            send::Availability::Unchanged
        }
    }
}
