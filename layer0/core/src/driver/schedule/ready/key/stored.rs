use std::num;

use o3::base::marker::ThreadBound;

use crate::driver::schedule::{ready, ready::key::DynamicIndex};

/// Lifetime-free exact key retained only by a driver-owned adapter.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Stored(Value, ThreadBound);

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(C, align(8))]
struct Value {
    index: num::NonZero<u32>,
    epoch: ready::Generation,
}

impl Stored {
    pub(in crate::driver) const fn from_parts(
        index: num::NonZero<u32>,
        epoch: ready::Generation,
    ) -> Self {
        Self(Value { index, epoch }, ThreadBound::NEW)
    }

    pub(in crate::driver) const fn index_code(self) -> num::NonZero<u32> {
        self.0.index
    }

    pub(in crate::driver) const fn dense(self) -> DynamicIndex {
        DynamicIndex(self.0.index)
    }

    pub(in crate::driver) fn epoch(self) -> ready::Generation {
        self.0.epoch
    }
    pub(in crate::driver::schedule::ready) const fn packed(self) -> u64 {
        ((self.0.epoch.get() as u64) << 32) | self.0.index.get() as u64
    }
}
