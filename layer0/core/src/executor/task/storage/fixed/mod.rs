use std::marker;

use o3::{
    alloc,
    base::marker::ThreadBound,
    depot::{
        arena::slab::{self, entries},
        capacity,
    },
};

use crate::executor::task::storage::caps;

pub mod direct;
mod id;
pub mod local;
pub mod schedule;

pub use id::Id;

type Domain<'d, D = ()> =
    marker::PhantomData<(crate::driver::schedule::Domain<'d, D>, ThreadBound)>;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Capacity {
    Available,
    Full,
}

/// Pinned task values with exact fixed capacity.
#[pin_project::pin_project(!Unpin)]
pub struct Slab<'d, F, const N: usize, D, S: slab::Storage = slab::Inline<N>> {
    #[pin]
    pub(in crate::executor::task::storage) inner: slab::Pinned<F, D, { u32::MAX }, false, 1, S>,
    driver: Domain<'d>,
}

impl<'d, F, const N: usize, D> Slab<'d, F, N, D> {
    pub fn new() -> Self {
        let _ = caps::Tasks::<N>::new();
        Self {
            inner: slab::Pinned::default(),
            driver: marker::PhantomData,
        }
    }
}

impl<'d, F, const N: usize, D> Default for Slab<'d, F, N, D> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'d, F, const N: usize, D, S: slab::Storage> Slab<'d, F, N, D, S>
where
    S::Plane<F, { u32::MAX }, entries::Exclusive>:
        slab::HeapPlane<F, { u32::MAX }, entries::Exclusive>,
{
    pub fn try_new() -> Result<Self, alloc::Error> {
        Self::try_with(capacity::Count::MAX)
    }

    pub fn try_with(physical: capacity::Count) -> Result<Self, alloc::Error> {
        let count = physical.min(capacity::Count::new(
            caps::Tasks::<N>::new().nonzero().get(),
        ));
        Ok(Self {
            inner: slab::Pinned::try_new(count)?,
            driver: marker::PhantomData,
        })
    }
}

impl<F, const N: usize, D, S: slab::Storage> Slab<'_, F, N, D, S> {
    pub fn capacity(&self) -> Capacity {
        if self.inner.is_full() {
            Capacity::Full
        } else {
            Capacity::Available
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Capacity>() == std::mem::size_of::<u8>());
    assert!(
        std::mem::size_of::<Slab<'static, u8, 1, ()>>()
            == std::mem::size_of::<slab::Pinned<u8, (), { u32::MAX }, false, 1, slab::Inline<1>>>()
    );
};
