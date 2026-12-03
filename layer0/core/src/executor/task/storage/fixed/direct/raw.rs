use std::marker;

use o3::{base::cell::region, depot::arena::slab, mem::slot};

use crate::executor::task::storage::fixed::Id;

#[must_use = "an admission must be consumed by insertion"]
pub struct Admit<'a, 's, 'd, F, D, S: slab::Storage> {
    pub(in crate::executor::task::storage) slot:
        slab::raw::Anchor<'a, F, D, { u32::MAX }, false, 1, S>,
    pub(in crate::executor::task::storage) proof: region::Identity<'s>,
    pub(in crate::executor::task::storage) driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'a, 's, 'd, F, D, S: slab::Storage> Admit<'a, 's, 'd, F, D, S> {
    pub fn vacant(&mut self) -> slot::raw::Vacant<'_, F> {
        slot::raw::Vacant::new(self.slot.uninit())
    }
}

impl<'a, 's, 'd, F, D, S: slab::Storage> Admit<'a, 's, 'd, F, D, S> {
    pub fn insert(
        mut self,
        fiber: F,
    ) -> (
        Id<'s, 'd, D>,
        slab::raw::Anchored<'a, F, D, { u32::MAX }, false, 1, S>,
    ) {
        self.slot.uninit().write(fiber);
        // SAFETY: this exact admission is initialized without any prior pin.
        unsafe { self.publish() }
    }

    /// # Safety
    /// This exact admission is initialized, unborrowed, and was not previously pinned.
    pub unsafe fn publish(
        self,
    ) -> (
        Id<'s, 'd, D>,
        slab::raw::Anchored<'a, F, D, { u32::MAX }, false, 1, S>,
    ) {
        // SAFETY: the caller completed this original reserved value before its first pin.
        let (key, live) = unsafe { self.slot.publish() };
        (Id::new(key.parts(), self.proof), live)
    }
}
