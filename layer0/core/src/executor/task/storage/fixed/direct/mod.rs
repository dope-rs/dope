use std::{marker, pin};

use o3::{
    base::cell::region,
    depot::arena::slab::{self, key},
};

use crate::executor::task::storage::{
    fixed::{Id, Slab, local, store},
    scope::Scope,
};

#[must_use = "an admission must be consumed by insertion"]
pub struct Admit<'a, 's, 'd, F, D, S: slab::Storage> {
    slot: store::Anchor<'a, F, D, S>,
    proof: region::Identity<'s>,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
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

impl<'s, 'd, F, const N: usize, D, S: slab::Storage>
    Scope<'s, pin::Pin<&mut Slab<'d, F, N, D, S>>>
{
    pub fn admit(&mut self) -> Option<Admit<'_, 's, 'd, F, D, S>> {
        Some(Admit {
            slot: self.source.as_mut().project().inner.vacant()?,
            proof: self.proof,
            driver: marker::PhantomData,
        })
    }

    pub fn entry<'a, K: Copy + Into<key::Parts>>(
        &'a mut self,
        id: &Id<'s, 'd, D, K>,
    ) -> Option<slab::raw::Anchored<'a, F, D, { u32::MAX }, false, 1, S>> {
        self.source.as_mut().project().inner.anchor(id.key.into())
    }

    pub fn remove<K: Copy + Into<key::Parts>>(&mut self, id: Id<'s, 'd, D, K>) -> local::Removal {
        match self.try_remove(id) {
            Ok(()) => local::Removal::Removed,
            Err(_) => local::Removal::Absent,
        }
    }

    pub fn try_remove<K: Copy + Into<key::Parts>>(
        &mut self,
        id: Id<'s, 'd, D, K>,
    ) -> Result<(), Id<'s, 'd, D, K>> {
        self.entry(&id).ok_or(id)?.discard();
        Ok(())
    }
}
