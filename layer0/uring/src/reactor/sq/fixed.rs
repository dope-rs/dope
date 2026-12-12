use std::{mem, num};

use dope_sys::{
    io::reactor::submit::Target,
    table::token::{self, Codec, Tuning as _},
};
use o3::base::num::bounded;

/// A fixed-file table index proven to fit the kernel's 24-bit field.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(transparent)]
pub struct Fixed(num::NonZero<u32>);

impl Fixed {
    pub const fn new(bytes: [u8; 3]) -> Self {
        let raw = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], 0]);
        Self(num::NonZero::<u32>::MIN.saturating_add(raw))
    }

    pub fn tuning<T: Codec>(self) -> T::Tuning {
        let index: <T::Context as token::Context>::Slot =
            bounded::raw::U32::clamp(self.index() as usize).into();
        T::Tuning::new(index)
    }

    pub(crate) const fn index(self) -> u32 {
        self.0.get() - 1
    }

    pub(crate) const fn encode(self) -> u32 {
        self.0.get()
    }
}

impl Target for Fixed {
    const ZERO: Self = Self::new([0; 3]);

    fn from_le(bytes: [u8; 3]) -> Self {
        Self::new(bytes)
    }
}

const _: () = {
    assert!(mem::size_of::<Fixed>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Option<Fixed>>() == mem::size_of::<u32>());
};
