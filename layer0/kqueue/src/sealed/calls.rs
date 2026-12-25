use dope_sys::kernel;
use std::os::fd::{self, AsRawFd as _};

/// the path of an open file, as macOS reports it
pub(crate) struct Path([u8; libc::PATH_MAX as usize]);

impl Path {
    pub(crate) fn of(file: fd::BorrowedFd<'_>) -> Result<Self, kernel::Error> {
        let mut path = Self([0; _]);
        // SAFETY: F_GETPATH writes a NUL-terminated path of at most PATH_MAX bytes
        unsafe {
            use libc::F_GETPATH;
            let done = libc::fcntl(file.as_raw_fd(), F_GETPATH, path.0.as_mut_ptr());
            kernel::raw::Native::zero(done)?;
        }
        Ok(path)
    }
}

impl AsRef<std::ffi::CStr> for Path {
    fn as_ref(&self) -> &std::ffi::CStr {
        std::ffi::CStr::from_bytes_until_nul(&self.0).unwrap_or_default()
    }
}

/// renames unless the new name exists; without `from`, relative to the current directory
pub(crate) fn claim(
    from: Option<fd::BorrowedFd<'_>>,
    old: &std::ffi::CStr,
    to: fd::BorrowedFd<'_>,
    new: &std::ffi::CStr,
) -> Result<(), kernel::Error> {
    use libc::AT_FDCWD;
    let from = from.map_or(AT_FDCWD, |dir| dir.as_raw_fd());
    // SAFETY: two directories and two NUL-terminated names, all live through the call
    let done = unsafe {
        use libc::{RENAME_EXCL, renameatx_np};
        renameatx_np(
            from,
            old.as_ptr(),
            to.as_raw_fd(),
            new.as_ptr(),
            RENAME_EXCL,
        )
    };
    kernel::raw::Native::zero(done)
}

/// flushes the disk's own cache too
pub(crate) fn sync(file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
    loop {
        // SAFETY: a command that takes no address
        let done = unsafe {
            use libc::F_FULLFSYNC;
            kernel::raw::Native::zero(libc::fcntl(file.as_raw_fd(), F_FULLFSYNC))
        };
        if done != Err(kernel::Error::EINTR) {
            return done;
        }
    }
}

/// how many threads the kernel counts in this process
pub(crate) fn threads() -> Option<i32> {
    use libc::{c_int, proc_taskinfo};
    use std::mem::MaybeUninit;
    let mut info = MaybeUninit::<proc_taskinfo>::uninit();
    let size = size_of::<proc_taskinfo>() as c_int;
    // SAFETY: the record has `size` bytes, and it is read only where the kernel has written them all
    unsafe {
        use libc::{PROC_PIDTASKINFO, getpid, proc_pidinfo};
        let place = info.as_mut_ptr().cast();
        let done = proc_pidinfo(getpid(), PROC_PIDTASKINFO, 0, place, size);
        if done == size {
            Some(info.assume_init().pti_threadnum)
        } else {
            None
        }
    }
}
