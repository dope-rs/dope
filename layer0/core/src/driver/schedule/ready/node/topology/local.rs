use std::{marker, mem, num::NonZero};

use o3::{
    depot::{array, queue::links},
    mem::Lease,
};

use crate::driver::schedule::ready;

pub trait Index: Copy + Eq {
    fn encode(self) -> links::Index;
    fn decode(code: Code<Self>) -> Self;
}

pub struct Code<I>(links::Index, marker::PhantomData<fn(I) -> I>);

pub(super) fn restore<I: Index>(endpoint: &super::Endpoint<'_, I>, local: links::Index) -> I {
    I::decode(Code(local, endpoint.local))
}

const _: () = {
    assert!(mem::size_of::<Lease<ready::TopologyKey<'static>>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Lease<ready::TopologyKey<'static>>>() == mem::align_of::<usize>());
};

impl Index for links::Index {
    fn encode(self) -> links::Index {
        self
    }

    fn decode(code: Code<Self>) -> Self {
        code.0
    }
}

impl<const N: usize> Index for array::Index<N, NonZero<u16>> {
    fn encode(self) -> links::Index {
        links::Index::from(NonZero::<u32>::from(NonZero::<u16>::from(self)))
    }

    fn decode(code: Code<Self>) -> Self {
        let Ok(index) = Self::try_from(code.0.get()) else {
            unreachable!("position")
        };
        index
    }
}
