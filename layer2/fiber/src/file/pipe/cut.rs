use crate::{file, time};
use std::{error, fmt};

/// why a stream has ended before its end
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cut {
    /// the peer gave it up, with this code
    Code(u64),
    /// its connection is over
    Lost,
    /// its file or its socket has failed, or there was no more time
    File(file::Fault),
}

impl From<file::Fault> for Cut {
    fn from(cause: file::Fault) -> Self {
        Self::File(cause)
    }
}

impl From<time::Elapsed> for Cut {
    fn from(cause: time::Elapsed) -> Self {
        Self::File(cause.into())
    }
}

impl fmt::Display for Cut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(code) => write!(f, "the peer gave the stream up with code {code}"),
            Self::Lost => f.write_str("the connection is over"),
            Self::File(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Cut {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::File(cause) => cause.source(),
            Self::Code(_) | Self::Lost => None,
        }
    }
}
