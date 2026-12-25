use crate::file;
use std::{os::fd, ptr};

/// the names in a folder, each with what lies under it, in the order of the disk
pub struct Names {
    all: ptr::NonNull<libc::DIR>,
    row: libc::dirent,
}

impl Names {
    pub fn open(folder: fd::BorrowedFd<'_>) -> Result<Self, file::Open> {
        use crate::{
            file::{CLOEXEC, DIR},
            kernel::raw::Native,
        };
        use std::os::fd::{AsRawFd as _, IntoRawFd as _};
        let own = file::Base::Dir(folder).open(c".", DIR | CLOEXEC, 0)?;
        // SAFETY: a folder of our own, which belongs to the stream if there is one
        let all = ptr::NonNull::new(unsafe {
            use libc::fdopendir;
            fdopendir(own.as_raw_fd())
        });
        let all = all.ok_or_else(Native::last)?;
        let _ = own.into_raw_fd();
        // SAFETY: a record of numbers and letters
        let row = unsafe {
            use std::mem::zeroed;
            zeroed()
        };
        Ok(Self { all, row })
    }

    /// some disks do not say with the name what lies there
    fn kind(&self, name: &std::ffi::CStr) -> Result<file::Kind, file::Open> {
        use libc::{DT_UNKNOWN, mode_t};
        if self.row.d_type != DT_UNKNOWN {
            return Ok((mode_t::from(self.row.d_type) << 12).into());
        }
        // SAFETY: the descriptor of the stream, which lives as long as `self`
        let folder = unsafe {
            use libc::dirfd;
            fd::BorrowedFd::borrow_raw(dirfd(self.all.as_ptr()))
        };
        Ok(mode_t::from(file::Base::Dir(folder).stat(name)?.mode).into())
    }
}

impl Iterator for Names {
    type Item = Result<(std::ffi::OsString, file::Kind), file::Open>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            use std::ptr::null_mut;
            let mut found = null_mut();
            // SAFETY: an open stream, and room for one row that is ours
            let code = unsafe {
                use libc::readdir_r;
                readdir_r(self.all.as_ptr(), &mut self.row, &mut found)
            };
            if code != 0 {
                use crate::kernel;
                use std::io;
                let cause = kernel::Error::from(io::Error::from_raw_os_error(code));
                return Some(Err(cause.into()));
            }
            if found.is_null() {
                return None;
            }
            // SAFETY: the call has written a name with its zero
            let name = unsafe { std::ffi::CStr::from_ptr(self.row.d_name.as_ptr()) };
            if !matches!(name.to_bytes(), b"." | b"..") {
                use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _};
                let own = OsStr::from_bytes(name.to_bytes()).into();
                return Some(self.kind(name).map(|kind| (own, kind)));
            }
        }
    }
}

impl Drop for Names {
    fn drop(&mut self) {
        // SAFETY: opened once, closed once
        unsafe {
            use libc::closedir;
            closedir(self.all.as_ptr())
        };
    }
}
