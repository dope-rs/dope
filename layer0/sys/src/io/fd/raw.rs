use std::os::fd::{self, AsRawFd as _};

use crate::{Errno, kernel};

/// Fallible descriptor decoding preserving the standard ownership contract.
pub trait Adopt: fd::FromRawFd + Sized {
    /// Decode a syscall that transfers one descriptor or returns minus one.
    ///
    /// # Safety
    /// `raw` is -1 or transfers ownership of one live nonnegative descriptor.
    /// On failure, `S` reads this call's positive, unchanged errno.
    unsafe fn try_adopt<S: kernel::raw::Source + ?Sized, E: From<Errno>>(
        raw: fd::RawFd,
    ) -> Result<Self, E> {
        // SAFETY: the caller retains the native return and unchanged failure errno.
        let value = unsafe { kernel::raw::Status::new(raw).try_value::<S, E>() }?;
        // SAFETY: the nonnegative syscall result transfers this descriptor.
        Ok(unsafe { Self::from_raw_fd(value.get()) })
    }
}

impl<T: fd::FromRawFd> Adopt for T {}

/// The exact two descriptors one native pair call writes.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Pair([fd::RawFd; 2]);

impl Pair {
    /// Retains one native pair call's exact writable destination.
    pub const fn new(raw: [fd::RawFd; 2]) -> Self {
        Self(raw)
    }

    /// Adopts both fresh descriptors one successful native pair call wrote.
    ///
    /// # Safety
    /// `raw` is that call's unchanged return and this is its exact destination.
    /// On failure, `S` reads this call's positive, unchanged errno.
    pub unsafe fn try_adopt<S: kernel::raw::Source + ?Sized, E: From<Errno>>(
        self,
        raw: libc::c_int,
    ) -> Result<(fd::OwnedFd, fd::OwnedFd), E> {
        // SAFETY: the native producer returns zero or -1 and retains its failure errno.
        unsafe { kernel::raw::Status::new(raw).try_zero::<S, E>() }?;
        let [left, right] = self.0;
        // SAFETY: that success transferred two distinct live descriptors to this caller once.
        Ok(unsafe {
            (
                <fd::OwnedFd as fd::FromRawFd>::from_raw_fd(left),
                <fd::OwnedFd as fd::FromRawFd>::from_raw_fd(right),
            )
        })
    }
}

pub(crate) fn write(file: fd::BorrowedFd<'_>, input: &[u8]) -> libc::ssize_t {
    // SAFETY: the borrowed descriptor and input remain live through this write.
    unsafe { libc::write(file.as_raw_fd(), input.as_ptr().cast(), input.len()) }
}
