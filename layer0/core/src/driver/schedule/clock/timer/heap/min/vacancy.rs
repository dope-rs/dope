use std::{marker, mem};

use crate::driver::schedule::clock::timer::heap::{self, Lease};

/// Exclusive proof that one resident slot is currently available.
pub struct Vacancy<'a, 'id, P: Ord, R, Tag = ()> {
    pub(super) vacant: heap::raw::Vacant<'a, P, R>,
    pub(super) brand: marker::PhantomData<fn(&'id Tag) -> &'id Tag>,
}

impl<'id, P: Ord, R, Tag> Vacancy<'_, 'id, P, R, Tag> {
    /// Leases the proved vacant resident slot in constant time.
    pub fn lease(self, item: R) -> Lease<'id, Tag> {
        Lease::new(self.vacant.lease(item))
    }
}

const _: () = {
    assert!(mem::size_of::<Vacancy<'_, '_, u8, u8>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Vacancy<'_, '_, u8, u8>>>() == mem::size_of::<usize>());
};
