use std::{mem, num::NonZero};

/// A direct-file slot whose complete index fits the native 24-bit domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Slot(NonZero<u32>);

impl Slot {
    pub const ZERO: Self = Self(NonZero::<u32>::MIN);

    pub const fn from_le([a, b, c]: [u8; 3]) -> Self {
        Self(NonZero::<u32>::MIN.saturating_add(u32::from_le_bytes([a, b, c, 0])))
    }

    pub const fn index(self) -> u32 {
        self.0.get() - 1
    }

    pub const fn encode(self) -> u32 {
        self.0.get()
    }
}

impl From<Slot> for u32 {
    fn from(slot: Slot) -> Self {
        slot.index()
    }
}

const _: () = {
    assert!(mem::size_of::<Slot>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Option<Slot>>() == mem::size_of::<u32>());
};
