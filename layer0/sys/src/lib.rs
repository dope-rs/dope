//! system calls with typed outcomes, and the rings shared with the kernel

use crate::kernel::sealed::code;
use o3::proof::range;
use std::{num, os};

pub mod fd;
pub mod file;
pub mod kernel;
pub mod ring;
mod sealed;
pub mod socket;
pub mod thread;
pub mod time;

pub use sealed::system::System;

/// little-endian targets only
const _: () = assert!(u16::from_ne_bytes([1, 0]) == 1);

pub const LIMIT: usize = i32::MAX as usize;
type Count = range::Fitted<u32, range::Degree<LIMIT>>;
type Positive = range::Fitted<num::NonZeroU32, range::Degree<LIMIT>>;

/// descriptors that child programs do not inherit
pub enum Cloexec {}

impl Cloexec {
    pub fn dup(file: os::fd::BorrowedFd<'_>) -> Result<os::fd::OwnedFd, kernel::Error> {
        use crate::kernel::sealed::dup;
        dup(file, 0)
    }

    pub fn set(file: os::fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        use libc::FD_CLOEXEC;
        kernel::raw::Native::zero(code::Code::Mark.run(file, FD_CLOEXEC))
    }
}

/// files on which no call blocks
pub enum Nonblock {}

impl Nonblock {
    /// clears the other status flags
    pub fn set(file: os::fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        kernel::raw::Native::zero(code::Code::Mode.run(file, libc::O_NONBLOCK))
    }

    /// keeps the other status flags
    pub(crate) fn join(file: os::fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        let modes = code::Code::Modes.run(file, 0);
        if modes < 0 {
            use crate::kernel::sealed::failure;
            use libc::ssize_t;
            return Err(failure(modes as ssize_t));
        }
        kernel::raw::Native::zero(code::Code::Mode.run(file, modes | libc::O_NONBLOCK))
    }
}
