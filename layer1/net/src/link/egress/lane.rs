use std::num::{self, NonZero};
use dope_core::driver::route::{indices, table::conn};
use o3::{base::num::bounded, depot::capacity};

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(transparent)]
pub struct Lane(NonZero<u32>);

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(transparent)]
pub struct LaneCount(NonZero<u32>);

/// Exact lane count rejected by the lane position encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Count {
    actual: num::NonZero<usize>,
}

impl Count {
    pub const MAXIMUM: usize = u32::MAX as usize - 1;

    const fn new(actual: num::NonZero<usize>) -> Self {
        Self { actual }
    }

    pub const fn actual(self) -> num::NonZero<usize> {
        self.actual
    }
}

impl Lane {
    /// Seals a nonzero lane position for collections reserving zero as empty.
    pub const fn at(position: NonZero<u32>) -> Self {
        Self(position)
    }

    /// Reuses a route slot proof as the corresponding metadata lane.
    pub fn from_slot(index: indices::SlotIndex) -> Self {
        Self(index.into())
    }

    pub const fn index(self) -> bounded::raw::U32<0, { u32::MAX - 1 }> {
        bounded::raw::U32::from_one(self.0)
    }

    pub const fn position(self) -> NonZero<u32> {
        self.0
    }
}

impl LaneCount {
    pub const fn try_new(count: num::NonZero<usize>) -> Result<Self, Count> {
        if count.get() >= u32::MAX as usize {
            return Err(Count::new(count));
        }
        Ok(Self(
            NonZero::<u32>::MIN.saturating_add(count.get() as u32 - 1),
        ))
    }

    pub const fn fixed<const N: usize>() -> Self {
        const {
            assert!(N != 0);
            assert!(N <= Count::MAXIMUM);
        }
        Self(NonZero::<u32>::MIN.saturating_add(N as u32 - 1))
    }

    pub const fn count(self) -> capacity::Count {
        capacity::Count::new(self.0.get())
    }

    pub const fn position(self) -> NonZero<u32> {
        self.0
    }
}

impl From<conn::Capacity> for LaneCount {
    fn from(count: conn::Capacity) -> Self {
        Self(count.count())
    }
}

const _: () = {
    assert!(std::mem::size_of::<Lane>() == std::mem::size_of::<NonZero<u32>>());
    assert!(std::mem::size_of::<Option<Lane>>() == std::mem::size_of::<Lane>());
    assert!(std::mem::size_of::<LaneCount>() == std::mem::size_of::<NonZero<u32>>());
    assert!(std::mem::size_of::<Option<LaneCount>>() == std::mem::size_of::<LaneCount>());
};

