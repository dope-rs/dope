use std::{marker, num};

use crate::driver::retained::flight::storage::is_layout_valid;

/// Packed index and generation bits echoed by an external completion source.
#[repr(transparent)]
#[derive(Clone, Copy, Debug)]
pub struct Echo<T: Copy, const INDEX_BITS: u32 = 32, const GENERATION_BITS: u32 = 32> {
    raw: num::NonZero<u64>,
    value: marker::PhantomData<fn() -> T>,
}

impl<T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32>
    Echo<T, INDEX_BITS, GENERATION_BITS>
{
    const INDEX_MASK: u64 = !u64::MAX.unbounded_shl(INDEX_BITS);
    const GENERATION_MASK: u64 =
        (!u64::MAX.unbounded_shl(GENERATION_BITS)).unbounded_shl(INDEX_BITS);

    pub(super) fn first(index: u32) -> Self {
        Self {
            raw: num::NonZero::<u64>::MIN.saturating_add(Self::INDEX_MASK) | u64::from(index),
            value: marker::PhantomData,
        }
    }

    pub const fn expose(self) -> u64 {
        self.raw.get()
    }

    pub fn from_exposed(raw: u64) -> Option<Self> {
        if !is_layout_valid::<INDEX_BITS, GENERATION_BITS>()
            || raw & !(Self::INDEX_MASK | Self::GENERATION_MASK) != 0
        {
            return None;
        }
        Self::admit(raw)
    }

    fn admit(raw: u64) -> Option<Self> {
        Some(Self {
            raw: num::NonZero::<u64>::new(raw & Self::GENERATION_MASK)? | raw,
            value: marker::PhantomData,
        })
    }

    pub(super) const fn index(self) -> u32 {
        (self.raw.get() & Self::INDEX_MASK) as u32
    }

    pub(super) fn next(self) -> Option<Self> {
        Self::admit(self.raw.get().wrapping_add(1u64 << INDEX_BITS))
    }
}

impl<T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32> PartialEq
    for Echo<T, INDEX_BITS, GENERATION_BITS>
{
    fn eq(&self, other: &Self) -> bool {
        self.raw == other.raw
    }
}

impl<T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32> Eq
    for Echo<T, INDEX_BITS, GENERATION_BITS>
{
}
