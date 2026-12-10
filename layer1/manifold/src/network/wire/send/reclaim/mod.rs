mod proof;
pub mod raw;
use dope_core::io::transfer;
pub(crate) use proof::Proof;

pub trait Credit: Copy {
    const EMPTY: Self;
    fn immediate(self) -> transfer::Len;
}

#[derive(Clone, Copy)]
pub struct Exact;

impl Credit for Exact {
    const EMPTY: Self = Self;

    fn immediate(self) -> transfer::Len {
        transfer::Len::ZERO
    }
}

impl Credit for transfer::Len {
    const EMPTY: Self = Self::ZERO;

    fn immediate(self) -> Self {
        self
    }
}

#[must_use]
#[repr(u8)]
pub enum Advance {
    Idle,
    Ready,
}

impl From<transfer::Len> for Advance {
    fn from(amount: transfer::Len) -> Self {
        if amount.is_zero() {
            Self::Idle
        } else {
            Self::Ready
        }
    }
}
