use crate::kernel;
use std::os::fd;

/// which side of a connection to shut down
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i32)]
pub enum How {
    Read = libc::SHUT_RD,
    Write = libc::SHUT_WR,
    Both = libc::SHUT_RDWR,
}

impl How {
    pub fn shutdown(self, file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        use crate::kernel::sealed::plain::shutdown;
        kernel::raw::Native::zero(shutdown(file, self as libc::c_int))
    }
}

/// the address family of a socket
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Domain {
    Inet4,
    Inet6,
    Unix,
}

impl Domain {
    pub fn open(
        self,
        kind: libc::c_int,
        protocol: libc::c_int,
    ) -> Result<fd::OwnedFd, kernel::Error> {
        use crate::kernel::sealed::plain::socket;
        let raw = socket(self.raw(), kind, protocol);
        // SAFETY: a fresh descriptor, or -1 with errno set
        unsafe { kernel::raw::Native::owned(raw) }
    }

    pub const fn raw(self) -> libc::c_int {
        use libc::{AF_INET, AF_INET6, AF_UNIX};
        match self {
            Self::Inet4 => AF_INET,
            Self::Inet6 => AF_INET6,
            Self::Unix => AF_UNIX,
        }
    }
}
