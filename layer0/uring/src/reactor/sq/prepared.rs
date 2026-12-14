use o3::depot::queue::ring;

use crate::reactor::sq::{Owned, sealed::Cursor};

#[must_use = "prepared submission entries must be pushed or released"]
pub struct Prepared<'queue, 'entries, T, const N: usize> {
    pub(super) slot: ring::raw::Reservation<'queue, Cursor, Owned<T>, N>,
    pub(super) entries: &'entries [Owned<T>; N],
}

impl<T, const N: usize> Prepared<'_, '_, T, N> {
    pub fn push(self) {
        self.slot.push(self.entries);
    }
}
