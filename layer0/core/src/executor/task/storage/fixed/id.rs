use std::marker;

use o3::{
    base::{cell::region, marker::ThreadBound},
    depot::arena::slab::key,
};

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

const _: () = {
    assert!(std::mem::size_of::<Id<'static, 'static, ()>>() == std::mem::size_of::<key::Parts>());
    assert!(
        std::mem::size_of::<Option<Id<'static, 'static, ()>>>()
            == std::mem::size_of::<key::Parts>()
    );
};
