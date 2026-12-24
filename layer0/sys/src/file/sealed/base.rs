use crate::{file, kernel};
use std::os::fd::{self, AsRawFd as _};

/// the directory that a path is relative to
#[derive(Clone, Copy, Debug)]
pub enum Base<'a> {
    Cwd,
    Dir(fd::BorrowedFd<'a>),
}

/// AT_FDCWD, the current directory
const CWD: fd::BorrowedFd<'static> = {
    // SAFETY: AT_FDCWD is not -1 and never closes
    unsafe {
        use libc::AT_FDCWD;
        fd::BorrowedFd::borrow_raw(AT_FDCWD)
    }
};

impl<'a> Base<'a> {
    const fn own(self) -> fd::BorrowedFd<'a> {
        match self {
            Self::Cwd => CWD,
            Self::Dir(dir) => dir,
        }
    }

    pub fn unlink(self, path: &std::ffi::CStr) -> Result<(), file::Lookup> {
        use crate::kernel::sealed::plain::unlinkat;
        let result = unlinkat(self.own(), path.into(), 0);
        kernel::raw::Native::zero(result).map_err(file::Lookup::from)
    }

    pub fn open(
        self,
        path: &std::ffi::CStr,
        flags: libc::c_int,
        mode: u32,
    ) -> Result<fd::OwnedFd, file::Open> {
        use libc::c_uint;
        let mode = mode as libc::mode_t as c_uint;
        loop {
            // SAFETY: the name and directory live through the call, and the result is a fresh descriptor
            let result = unsafe {
                use libc::openat;
                let raw = openat(self.own().as_raw_fd(), path.as_ptr(), flags, mode);
                kernel::raw::Native::owned(raw)
            };
            use crate::kernel::pending;
            use std::task::Poll;
            if let Poll::Ready(done) = pending(result) {
                return Ok(done?);
            }
        }
    }

    pub fn rename(
        self,
        old: &std::ffi::CStr,
        to: Base<'_>,
        new: &std::ffi::CStr,
    ) -> Result<(), file::Open> {
        use crate::kernel::sealed::plain::renameat;
        let result = renameat(self.own(), old.into(), to.own(), new.into());
        kernel::raw::Native::zero(result).map_err(file::Open::from)
    }

    /// adds a hard link to a file
    pub fn link(
        self,
        old: &std::ffi::CStr,
        to: Base<'_>,
        new: &std::ffi::CStr,
    ) -> Result<(), file::Open> {
        use crate::kernel::sealed::plain::linkat;
        let result = linkat(self.own(), old.into(), to.own(), new.into(), 0);
        kernel::raw::Native::zero(result).map_err(file::Open::from)
    }

    pub fn mkdir(self, path: &std::ffi::CStr, mode: u32) -> Result<(), file::Open> {
        use crate::kernel::sealed::plain::mkdirat;
        let result = mkdirat(self.own(), path.into(), mode as libc::mode_t);
        kernel::raw::Native::zero(result).map_err(file::Open::from)
    }
}
