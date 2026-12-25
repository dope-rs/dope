use crate::{file, time};
use dope_sys::socket::{self, addr};
use std::{error, fmt};

/// why nobody answers
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// the path is empty, or too long for a socket
    Path(addr::Path),
    /// nobody takes the connection
    Dial(socket::Connect),
    /// the question has failed by itself, or there was no more time
    File(file::Fault),
}

impl From<file::Fault> for Fault {
    fn from(cause: file::Fault) -> Self {
        use dope_sys::kernel::Error;
        match cause {
            file::Fault::File(cause) => Self::Dial(Error::from(cause).into()),
            _ => Self::File(cause),
        }
    }
}

impl From<time::Elapsed> for Fault {
    fn from(cause: time::Elapsed) -> Self {
        Self::File(cause.into())
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path(cause) => cause.fmt(f),
            Self::Dial(
                socket::Connect::Refused(cause)
                | socket::Connect::Missing(cause)
                | socket::Connect::Failed(cause),
            ) => cause.fmt(f),
            Self::File(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Fault {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Path(_) | Self::Dial(_) => None,
            Self::File(cause) => cause.source(),
        }
    }
}
