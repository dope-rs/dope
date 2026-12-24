use std::os::fd::{self, AsRawFd as _};

/// the `fcntl` commands that take an integer or nothing
#[derive(Clone, Copy)]
#[repr(i32)]
pub(crate) enum Code {
    Dup = libc::F_DUPFD_CLOEXEC,
    Mark = libc::F_SETFD,
    Modes = libc::F_GETFL,
    Mode = libc::F_SETFL,
}

impl Code {
    pub(crate) fn run(self, file: fd::BorrowedFd<'_>, number: libc::c_int) -> libc::c_int {
        // SAFETY: a live descriptor and a command that takes no address
        unsafe {
            use libc::fcntl;
            fcntl(file.as_raw_fd(), self as libc::c_int, number)
        }
    }
}
