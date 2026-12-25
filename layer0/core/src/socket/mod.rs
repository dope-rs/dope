use dope_sys::socket::{self, Prepare as _};
use o3::proof::{Primal as _, range};
use std::{fmt, net, num, os::fd};

pub use door::Door;
pub use doors::Doors;
pub(crate) use patience::Patience;
pub use peer::Peer;
pub use unix::Unix;

mod door;
mod doors;
mod patience;
mod peer;
mod unix;

pub mod install;
pub mod option;

type Positive = range::Fitted<num::NonZeroU32, range::Degree<{ dope_sys::LIMIT }>>;

/// the step at which opening a socket failed
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Op {
    Address,
    Port,
    Df,
    Listen,
    Receive,
    Send,
    Steer,
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Address => "SO_REUSEADDR",
            Self::Port => "SO_REUSEPORT",
            Self::Df => "the option that forbids fragments",
            Self::Listen => "listen",
            Self::Receive => "SO_RCVBUF",
            Self::Send => "SO_SNDBUF",
            Self::Steer => "SO_ATTACH_REUSEPORT_CBPF",
        })
    }
}

pub(crate) fn open(
    domain: socket::Domain,
    kind: socket::Kind,
) -> Result<fd::OwnedFd, install::Error> {
    native::Host::open(domain, kind).map_err(install::Error::Open)
}

pub(crate) fn local(fd: fd::BorrowedFd<'_>) -> Result<net::SocketAddr, install::Error> {
    use dope_sys::socket::addr::Storage;
    let mut storage = Storage::BLANK;
    socket::Addr::local(fd, &mut storage)
        .map_err(install::Error::Local)?
        .into_std()
        .map_err(install::Error::Address)
}

pub(crate) fn bind(
    fd: fd::BorrowedFd<'_>,
    address: socket::Addr<'_>,
) -> Result<(), install::Error> {
    address.bind(fd).map_err(install::Error::Bind)
}

pub(crate) fn enable<const PORT: bool>(fd: fd::BorrowedFd<'_>) -> Result<(), install::Error> {
    use dope_sys::socket::option::Kind;
    Kind::reuse::<PORT>(fd).map_err(|cause| {
        let op = if PORT { Op::Port } else { Op::Address };
        install::Error::syscall(op, cause)
    })
}

/// the listen backlog
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Backlog(Positive);

impl Backlog {
    pub const MAX: Self = Self::fixed::<{ dope_sys::LIMIT as u64 }>();

    pub const fn fixed<const VALUE: u64>() -> Self {
        Self(Positive::fixed::<VALUE>())
    }

    /// at most `count`, as far as the kernel counts
    pub fn of(count: num::NonZeroU32) -> Self {
        Self(Positive::try_new(count.get()).unwrap_or(Self::MAX.0))
    }

    fn listen(self, fd: fd::BorrowedFd<'_>, options: &option::Set) -> Result<(), install::Error> {
        use dope_sys::socket::addr::Bind;
        options.apply(fd).map_err(install::Error::Option)?;
        let done = native::Host::listen(fd, self.0.get().get().cast_signed());
        done.map_err(|cause| match cause.into() {
            // sockets bound at the same moment only clash here
            Bind::Taken => install::Error::Bind(Bind::Taken),
            _ => install::Error::syscall(Op::Listen, cause),
        })
    }
}
