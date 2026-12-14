use std::{mem, num::NonZero};

use o3::{
    base::num::bounded,
    buffer::{bytes::bounded::MAX, storage::provided::native},
};

use crate::io::socket::addr;

pub mod buffer;
mod cleanup;
mod error;
mod failure;
pub use cleanup::Cleanup;
pub use error::Error;
pub use failure::Failure;

/// The immutable layout retained by a native receive projection.
pub trait Context {
    fn layout(&self) -> Receive;
}

impl Context for (native::raw::Address, Receive) {
    fn layout(&self) -> Receive {
        self.1
    }
}

impl Context for native::raw::Mapped<Receive> {
    fn layout(&self) -> Receive {
        *self.geometry()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Entries(NonZero<u16>);

impl Entries {
    pub const MAX: u32 = 32_768;

    pub const fn new(count: u32) -> Option<Self> {
        if count < 2 || count > Self::MAX {
            return None;
        }
        Some(Self(NonZero::<u16>::MIN.saturating_add(count as u16 - 1)))
    }

    pub const fn fixed<const COUNT: u16>() -> Self {
        const { assert!(COUNT >= 2 && COUNT as u32 <= Self::MAX) };
        Self(NonZero::<u16>::MIN.saturating_add(COUNT - 1))
    }

    pub const fn nonzero(self) -> NonZero<u16> {
        self.0
    }
}

type Width = bounded::raw::NonZeroU32<1, { MAX as u32 }>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receive {
    pub slots: Entries,
    pub width: Width,
}

const _: () = assert!(Entries::MAX as usize <= isize::MAX as usize / MAX);

impl Receive {
    pub const PREFIX: usize = 4 * mem::size_of::<u32>();
    pub const HEADER: usize = Self::PREFIX + addr::CAPACITY;
    pub const CANARY: NonZero<u32> = Width::fixed::<{ Self::HEADER + 1 }>().nonzero();

    pub const PROBE: Self = Self::fixed::<2, { Self::CANARY.get() }>();

    pub const fn fixed<const COUNT: u16, const BYTES: u32>() -> Self {
        Self {
            slots: Entries::fixed::<COUNT>(),
            width: Width::exact::<BYTES>(),
        }
    }

    pub const fn accounts(self) -> u32 {
        self.slots.nonzero().get() as u32 - 1
    }
}

impl native::raw::Geometry for Receive {
    fn entries(self) -> NonZero<u16> {
        self.slots.nonzero()
    }

    fn width(self) -> Width {
        self.width
    }
}
