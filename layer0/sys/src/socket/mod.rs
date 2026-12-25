use crate::kernel;
use std::{mem, num, os::fd};

pub mod accept;
pub mod addr;
pub mod msg;
pub mod option;
mod sealed;

pub use sealed::{
    addr::Addr,
    requests::{Domain, How},
};

/// flags of a send: no SIGPIPE, and for `NOW` no waiting either
pub(crate) const QUIET: libc::c_int = libc::MSG_NOSIGNAL;
pub const NOW: libc::c_int = QUIET | libc::MSG_DONTWAIT;

/// which step failed while opening a socket
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Create {
    Socket(kernel::Error),
    Cloexec(kernel::Error),
    Sigpipe(kernel::Error),
    Inline(kernel::Error),
}

const _: () = assert!(mem::size_of::<Create>() == 2 * mem::size_of::<u32>());

impl From<Create> for kernel::Error {
    fn from(error: Create) -> Self {
        match error {
            Create::Socket(cause)
            | Create::Cloexec(cause)
            | Create::Sigpipe(cause)
            | Create::Inline(cause) => cause,
        }
    }
}

/// why a connect failed
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Connect {
    Refused(kernel::Error),
    Missing(kernel::Error),
    Failed(kernel::Error),
}

impl From<kernel::Error> for Connect {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::ECONNREFUSED => Self::Refused(code),
            kernel::Error::ENOENT => Self::Missing(code),
            _ => Self::Failed(code),
        }
    }
}

/// a stream or a datagram socket
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Stream,
    Dgram,
}

impl Kind {
    pub const fn raw(self) -> libc::c_int {
        use libc::{SOCK_DGRAM, SOCK_STREAM};
        match self {
            Self::Stream => SOCK_STREAM,
            Self::Dgram => SOCK_DGRAM,
        }
    }
}

/// how each system opens and prepares a socket
pub trait Prepare {
    /// of many listeners at one address each gets its share of the guests
    const SPREADS: bool;
    /// a listener may join one at a closer address of its port; else both must ask for SO_REUSEPORT
    const NESTS: bool;
    /// of many sockets at one address each gets the packets that `steer` leads to it
    const STEERS: bool;

    fn open(domain: Domain, kind: Kind) -> Result<fd::OwnedFd, Create>;

    fn dial(domain: Domain) -> Result<fd::OwnedFd, kernel::Error> {
        let file = Self::open(domain, Kind::Stream)?;
        if domain != Domain::Unix {
            use libc::{IPPROTO_TCP, TCP_NODELAY};
            use std::os::fd::AsFd as _;
            option::Kind::set(file.as_fd(), IPPROTO_TCP, TCP_NODELAY, &[1])?;
        }
        Ok(file)
    }

    fn stream(domain: Domain, options: &option::Values) -> Result<fd::OwnedFd, kernel::Error>
    where
        Self: option::Source,
    {
        use std::os::fd::AsFd as _;
        let file = Self::dial(domain)?;
        Self::all(file.as_fd(), options)?;
        Ok(file)
    }

    /// leads each packet of an address to one of its `count` sockets, by the connection ID `ahead` bytes behind its start
    fn steer(_: fd::BorrowedFd<'_>, _: num::NonZeroU16, _: u8) -> Result<(), kernel::Error> {
        Err(kernel::Error::EOPNOTSUPP)
    }

    /// makes a bound socket listen, with a backlog of `depth`
    fn listen(file: fd::BorrowedFd<'_>, depth: libc::c_int) -> Result<(), kernel::Error> {
        use crate::kernel::{raw::Native, sealed::plain::listen};
        Native::zero(listen(file, depth))
    }
}
