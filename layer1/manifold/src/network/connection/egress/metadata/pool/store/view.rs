use std::cell;

use dope_core::io::transfer;

use dope_net::link::egress::data;

/// The immutable owner and its exact unconsumed suffix from one occupied cell.
pub(in crate) struct View<'a, T, P: data::position::State = ()> {
    pub(super) source: &'a T,
    pub(super) total: transfer::NonZero,
    pub(super) remaining: transfer::NonZero,
    pub(super) position: &'a cell::Cell<P>,
}

impl<'a, T, P: data::position::State> View<'a, T, P> {
    pub(in crate) fn chunks<'d>(self) -> T::Cursor<'a>
    where
        T: data::raw::Payload<'d, Position = P>,
    {
        let total = transfer::Len::from_nonzero(self.total);
        let rest = transfer::Len::from_nonzero(self.remaining);
        let offset = data::Offset::from_len(total.abs_diff(rest));
        let mut position = self.position.get();
        // SAFETY: this cell resets its checkpoint whenever it replaces the owner.
        // Positive stored credit proves this exact immutable source has a suffix.
        let cursor = unsafe { self.source.resume(&mut position, offset) };
        self.position.set(position);
        cursor
    }
}
