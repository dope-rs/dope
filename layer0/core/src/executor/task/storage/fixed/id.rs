use std::marker;

use o3::{
    base::{cell::region, marker::ThreadBound, num::Epoch},
    depot::arena::slab::{external, key},
};

use crate::executor::task::storage::fixed::schedule::ready;

#[must_use = "dropping a task identity does not remove its fiber"]
pub struct Id<'s, 'd, D, K = key::Parts> {
    pub(in crate::executor::task::storage) key: K,
    _proof: region::Identity<'s>,
    domain: marker::PhantomData<(&'d mut &'d (), fn(D) -> D, ThreadBound)>,
}

impl<'s, 'd, D, K> Id<'s, 'd, D, K> {
    pub(super) const fn new(key: K, proof: region::Identity<'s>) -> Self {
        Self {
            key,
            _proof: proof,
            domain: marker::PhantomData,
        }
    }
}

impl<'s, 'd, D> Id<'s, 'd, D, external::Key<Epoch>> {
    pub fn position(&self) -> ready::Global {
        ready::Global::from_slot(self.key.index())
    }
}

const _: () = {
    assert!(std::mem::size_of::<Id<'static, 'static, ()>>() == std::mem::size_of::<key::Parts>());
    assert!(
        std::mem::size_of::<Option<Id<'static, 'static, ()>>>()
            == std::mem::size_of::<key::Parts>()
    );
};
