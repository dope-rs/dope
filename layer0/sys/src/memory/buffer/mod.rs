use std::num;

use o3::{
    base::num::bounded,
    buffer::{bytes::bounded::MAX, storage::provided::native},
};

use crate::{engine::admit::Issued, memory::Sealed, ring::cqe::flags::Buffer};

pub mod canary;
pub mod provided;

pub trait Layout: native::raw::Geometry + Sealed {
    fn capacity(self) -> num::NonZero<u32> {
        self.width().nonzero()
    }
}

pub trait Extent: Sealed {
    type Length: Copy
        + From<bounded::raw::U32<0, { MAX as u32 }>>
        + Into<bounded::raw::U32<0, { MAX as u32 }>>;
    type Capacity: Copy + Into<num::NonZero<u32>>;
}

impl Extent for () {
    type Length = bounded::raw::U32<0, { MAX as u32 }>;
    type Capacity = num::NonZero<u32>;
}

pub trait Receive: Layout {
    type Extent: Extent;

    fn limit(self) -> <Self::Extent as Extent>::Capacity;
}

pub trait Canary: Receive {
    const LAYOUT: Self;
}

/// Returns a receive slot to its original native storage owner.
pub trait Release {
    fn release(issued: Issued<&mut Self, (), Buffer>);
}
