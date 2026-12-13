use std::{mem, num};

use o3::base::{Zero, num::bounded};

use crate::io::{datagram::payload, transfer};

type Positive = bounded::raw::NonZeroU32<1, { transfer::MAX_BYTES as u32 }>;

/// A positive byte count representable by every backend and completion ABI.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(transparent)]
pub struct NonZero(Positive);

impl NonZero {
    pub(super) const fn new(len: transfer::Len) -> Option<Self> {
        match len.0.nonzero() {
            Some(len) => Some(Self(len)),
            None => None,
        }
    }

    /// Admits one nonzero byte count that fits the transfer ABI bound.
    pub const fn try_new(bytes: usize) -> Option<Self> {
        match Positive::from_usize(bytes) {
            Some(count) => Some(Self(count)),
            None => None,
        }
    }

    pub(crate) const fn from_payload(len: payload::Len) -> Self {
        Self(len.nonzero())
    }

    pub const fn from_bound<const MAX: u32>(bytes: bounded::raw::NonZeroU32<1, MAX>) -> Self {
        Self(bytes.extend::<0, { transfer::MAX_BYTES as u32 }>())
    }

    pub const fn fixed<const BYTES: u32>() -> Self {
        Self(Positive::exact::<BYTES>())
    }

    pub const fn fixed_size<const BYTES: usize>() -> Self {
        Self(Positive::fixed::<BYTES>())
    }

    pub const fn bound(self) -> Positive {
        self.0
    }

    #[must_use]
    pub const fn into_nonzero(self) -> num::NonZero<u32> {
        self.0.nonzero()
    }

    #[must_use]
    pub const fn widen(self) -> num::NonZero<usize> {
        num::NonZero::<usize>::MIN.saturating_add(self.0.get() as usize - 1)
    }

    /// A positive input and bounded sum place the final offset in `0..i32::MAX`.
    pub fn checked_add(
        self,
        bytes: transfer::Len,
    ) -> Result<Self, bounded::Overflow<{ transfer::MAX_BYTES as u32 }>> {
        Self::try_from(self.widen().saturating_add(bytes.into_raw()))
    }
}

impl TryFrom<num::NonZero<usize>> for NonZero {
    type Error = bounded::Overflow<{ transfer::MAX_BYTES as u32 }>;

    fn try_from(value: num::NonZero<usize>) -> Result<Self, Self::Error> {
        Ok(Self(Positive::try_usize(value)?))
    }
}

impl TryFrom<transfer::Len> for NonZero {
    type Error = Zero;

    fn try_from(len: transfer::Len) -> Result<Self, Self::Error> {
        match Self::new(len) {
            Some(len) => Ok(len),
            None => Err(Zero),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<NonZero>() == mem::size_of::<transfer::Len>());
    assert!(mem::size_of::<Option<NonZero>>() == mem::size_of::<transfer::Len>());
    assert!(mem::size_of::<Result<NonZero, Zero>>() == mem::size_of::<transfer::Len>());
};

impl From<NonZero> for num::NonZero<u32> {
    fn from(bytes: NonZero) -> Self {
        bytes.into_nonzero()
    }
}
