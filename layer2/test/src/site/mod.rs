use dope::{queue, wake};
use dope_sys::ring;
use o3::proof::region;
use std::marker;

pub(super) mod ear;
pub(super) mod stock;

/// what a test runs with: its ring and its stock
pub struct Site<'r, 'd, S: crate::Stock + 'd, K: ring::raw::Kernel> {
    pub ring: &'r mut queue::Ring<'d, K>,
    pub seed: region::Sprout<'d, ()>,
    pub bell: &'d wake::Bell,
    pub store: &'d mut S,
    pub bed: &'d mut S::Bed<'d>,
}

struct Run<S, F>(F, marker::PhantomData<fn(S)>);

impl<S, F> Run<S, F> {
    const fn new(test: F) -> Self {
        Self(test, marker::PhantomData)
    }
}

impl<K, S, T, F> queue::Start<K> for Run<S, F>
where
    K: ring::raw::Kernel,
    S: crate::Stock,
    F: FnOnce(Site<'_, '_, S, K>) -> T,
{
    type Store = (S, wake::Bell);
    type Bed<'d>
        = S::Bed<'d>
    where
        Self: 'd;
    type Out = T;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        seed: region::Sprout<'d, ()>,
        (store, bell): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> T
    where
        Self: 'd,
    {
        (self.0)(Site {
            ring,
            seed,
            bell,
            store,
            bed,
        })
    }
}
