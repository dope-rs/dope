mod proof;
use dope_core::io::transfer;
pub(crate) use proof::Proof;
use std::marker::PhantomData;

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

pub trait Completion: Sized {
    fn completed(credit: transfer::Len) -> Self;
    fn direct(self) -> Option<transfer::Len>;
}

impl Completion for transfer::Len {
    fn completed(credit: Self) -> Self {
        credit
    }

    fn direct(self) -> Option<transfer::Len> {
        Some(self)
    }
}

impl<S> Completion for PhantomData<S> {
    fn completed(_: transfer::Len) -> Self {
        PhantomData
    }

    fn direct(self) -> Option<transfer::Len> {
        None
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
