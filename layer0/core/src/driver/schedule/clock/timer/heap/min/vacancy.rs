use std::mem;

use crate::driver::schedule::clock::timer::heap::{self, Lease, Min};

/// Exclusive proof that one resident slot is currently available.
pub struct Vacancy<'a, 'id, P: Ord, R, Tag = ()> {
    pub(super) heap: Min<'a, 'id, P, R, Tag>,
    pub(super) free: heap::raw::Free,
}

impl<'a, 'id, P: Ord, R, Tag> Vacancy<'a, 'id, P, R, Tag> {
    /// Leases the proved vacant resident slot in constant time.
    pub fn lease(self, item: R) -> Lease<'id, Tag> {
        let slot = self.heap.core.lease(item, self.free);
        Lease::new(slot)
    }
}

const _: () = {
    assert!(mem::size_of::<Vacancy<'_, '_, u8, u8>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Vacancy<'_, '_, u8, u8>>>() == mem::size_of::<usize>());
};
