use dope_sys::{
    kernel,
    socket::{addr, option},
};
use std::{error, fmt};

/// why a socket did not open
#[derive(PartialEq, Eq, Debug)]
pub enum Error {
    Open(dope_sys::socket::Create),
    Address(addr::Error),
    Bind(addr::Bind),
    /// the path holds something that is not a socket
    File,
    /// the path holds a dead socket, and its folder cannot be locked to remove it
    Left,
    Local(addr::Local),
    Option(option::Failure),
    System {
        op: crate::socket::Op,
        fault: kernel::Error,
    },
}

impl Error {
    pub(crate) const fn syscall(op: crate::socket::Op, fault: kernel::Error) -> Self {
        Self::System { op, fault }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open(cause) => write!(f, "no socket: {}", kernel::Error::from(*cause)),
            Self::Address(cause) => cause.fmt(f),
            Self::Bind(cause) => cause.fmt(f),
            Self::File => f.write_str("a file that is no socket stands there"),
            Self::Left => f.write_str(
                "the socket of a server that is gone stands there, \
                 and its folder cannot be locked (flock): remove it by hand",
            ),
            Self::Local(cause) => write!(f, "no address of its own: {cause}"),
            Self::Option(cause) => write!(f, "an option of the socket is refused: {cause}"),
            Self::System { op, fault } => write!(f, "{op}: {fault}"),
        }
    }
}

impl error::Error for Error {}
