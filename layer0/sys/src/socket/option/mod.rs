use crate::kernel;
use std::{error, fmt};

mod sealed;
mod source;

pub use sealed::kind::Kind;
pub use source::Source;

/// options set on a stream before its first use
#[derive(Clone, Copy)]
pub struct Values {
    /// TCP_NODELAY, and the most unsent bytes in the kernel
    pub unsent: Option<libc::c_int>,
    /// keepalive: seconds idle, and seconds between the three probes
    pub alive: Option<[libc::c_int; 2]>,
    /// what the kernel holds of a connection when it begins: received, and sent
    pub room: Option<[libc::c_int; 2]>,
}

/// why an option was refused
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Rejected(kernel::Error),
    Failed(kernel::Error),
}

impl From<kernel::Error> for Failure {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::EINVAL => Self::Rejected(code),
            _ => Self::Failed(code),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(cause) | Self::Failed(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Failure {}
