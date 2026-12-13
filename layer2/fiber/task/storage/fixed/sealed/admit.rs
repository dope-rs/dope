use std::marker;

use o3::{base::cell::region, depot::arena::slab};

use crate::task::storage::fixed::Id;

#[must_use = "an admission must be consumed by insertion"]
pub struct Admit<'a, 's, 'd, F, D, S: slab::Storage> {
    pub(in crate::task::storage) slot:
        slab::raw::Anchored<'a, F, D, { u32::MAX }, false, 1, S, false>,
    pub(in crate::task::storage) proof: region::Identity<'s>,
    pub(in crate::task::storage) driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'a, 's, 'd, F, D, S: slab::Storage> Admit<'a, 's, 'd, F, D, S> {
    pub fn insert(
        self,
        fiber: F,
    ) -> (
        Id<'s, 'd, D>,
        slab::raw::Anchored<'a, F, D, { u32::MAX }, false, 1, S>,
    ) {
        let (key, live) = self.slot.occupy(fiber);
        (Id::new(key.parts(), self.proof), live)
    }
}
