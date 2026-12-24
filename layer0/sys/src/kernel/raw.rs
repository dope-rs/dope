use crate::kernel::{
    self,
    sealed::{self, errno},
};
use std::{fmt, os::fd};

/// an errno, and the checks that turn a raw result into one
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct Native(pub(super) errno::Errno);

impl Native {
    pub fn zero(raw: impl Into<libc::c_long>) -> Result<(), kernel::Error> {
        match raw.into() {
            0 => Ok(()),
            value => Err(sealed::failure(value as libc::ssize_t)),
        }
    }

    /// # Safety
    ///
    /// `raw` is a fresh descriptor that nobody else owns, or -1 with errno still set
    pub unsafe fn owned(raw: impl Into<libc::c_long>) -> Result<fd::OwnedFd, kernel::Error> {
        use std::os::fd::{FromRawFd as _, RawFd};
        let value = raw.into();
        match RawFd::try_from(value) {
            // SAFETY: a fresh descriptor by contract, and it is not negative
            Ok(file) if file >= 0 => Ok(unsafe { fd::OwnedFd::from_raw_fd(file) }),
            _ => Err(sealed::failure(value as libc::ssize_t)),
        }
    }

    pub fn last() -> kernel::Error {
        use std::io::Error;
        Error::last_os_error().into()
    }

    /// for a call that cannot fail in a correct program
    pub fn must(raw: libc::c_int) {
        if let Err(code) = Self::zero(raw) {
            Self::invalid(format_args!("call {code}"));
        }
    }

    /// try to report a broken kernel contract on stderr, then exit the process with status 70
    #[cold]
    pub fn invalid(cause: fmt::Arguments<'_>) -> ! {
        use crate::{fd::Output, kernel::sealed::plain::_exit};
        use std::{io::Write as _, mem::take};
        const EX_SOFTWARE: libc::c_int = 70;
        let mut bytes = [0u8; 192];
        let mut out = bytes.as_mut_slice();
        if let Ok(()) = write!(&mut out, "kernel {cause}")
            && let Some((newline, rest)) = take(&mut out).split_first_mut()
        {
            *newline = b'\n';
            out = rest;
        }
        let left = out.len();
        let _ = Output::Stderr.offer(&bytes[..bytes.len() - left]);
        _exit(EX_SOFTWARE)
    }
}
