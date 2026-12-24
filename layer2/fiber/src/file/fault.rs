use crate::{ask, time};
use dope_manifold::desk;
use dope_sys::file;
use std::{error, fmt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    File(file::Open),
    Miss(desk::Miss),
    Full(ask::Full),
    Late(time::Elapsed),
}

impl From<file::Open> for Fault {
    fn from(cause: file::Open) -> Self {
        Self::File(cause)
    }
}

impl From<desk::Miss> for Fault {
    fn from(cause: desk::Miss) -> Self {
        Self::Miss(cause)
    }
}

impl From<ask::Full> for Fault {
    fn from(cause: ask::Full) -> Self {
        Self::Full(cause)
    }
}

impl From<time::Elapsed> for Fault {
    fn from(cause: time::Elapsed) -> Self {
        Self::Late(cause)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(cause) => {
                use dope_sys::kernel::Error;
                Error::from(*cause).fmt(f)
            }
            Self::Miss(cause) => write!(f, "the disk does not answer: {cause}"),
            Self::Full(cause) => cause.fmt(f),
            Self::Late(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Fault {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::File(_) => None,
            Self::Miss(cause) => cause.source(),
            Self::Full(cause) => cause.source(),
            Self::Late(cause) => cause.source(),
        }
    }
}
