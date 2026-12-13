use std::{marker, mem, num};

pub use source::Source;

pub mod errno;
pub mod raw;

mod sealed;
mod source;

/// Exact value observed in the thread-local errno slot after a rejected syscall.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Errno<O>(crate::Errno, marker::PhantomData<fn() -> O>);

impl<O> Errno<O> {
    pub const fn code(&self) -> num::NonZero<i32> {
        self.0.code()
    }

    pub const fn is_code(self, code: crate::Errno) -> bool {
        self.0.code().get() == code.code().get()
    }
}

impl<O> From<crate::Errno> for Errno<O> {
    fn from(code: crate::Errno) -> Self {
        Self(code, marker::PhantomData)
    }
}

impl<O> From<Errno<O>> for crate::Errno {
    fn from(error: Errno<O>) -> Self {
        error.0
    }
}

/// The exact scalar rejected by one native result domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Invalid {
    pub actual: libc::ssize_t,
    pub minimum: libc::ssize_t,
    pub maximum: libc::ssize_t,
}

const _: () = {
    assert!(mem::size_of::<Errno<()>>() == mem::size_of::<i32>());
    assert!(mem::size_of::<Result<(), Errno<()>>>() == mem::size_of::<i32>());
};
