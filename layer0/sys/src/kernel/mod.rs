use std::{fmt, io::stderr, marker, mem, num, os::fd::AsFd as _, process};

use crate::io::fd;

pub use source::Source;

pub mod errno;
pub mod raw;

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

/// A nonnegative result admitted at the syscall boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Value(libc::c_int);

impl Value {
    pub const fn get(self) -> libc::c_int {
        self.0
    }
}

/// Native failures that prevent releasing worker or driver storage, or an armed watchdog.
#[derive(Debug)]
pub enum Fatal<'a> {
    Join(crate::Errno),
    TimerDelete(crate::Errno),
    TimerRefresh(crate::Errno),
    /// Native retirement failed while borrowed driver storage remains live.
    Retirement(fmt::Arguments<'a>),
}

impl Fatal<'_> {
    /// Stops before workers, kernel borrows, or live watchdogs can outlive their owners.
    #[cold]
    pub fn terminate(self) -> ! {
        let message = format!("fatal native: {self:?}\n");
        let stderr = stderr();
        let _ = fd::raw::write(stderr.as_fd(), message.as_bytes());
        process::abort()
    }
}
