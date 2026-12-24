use dope_sys::kernel;
use std::{error, fmt};

/// why a kind cannot be mounted
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Miss {
    Rows {
        most: u32,
    },
    /// `Plan::files` is too small
    Files,
    Field,
    Pool(kernel::Error),
}

impl fmt::Display for Miss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rows { most } => {
                write!(f, "a worker holds {most} connections of one kind at most")
            }
            Self::Files => f.write_str("the ring has no file slot left"),
            Self::Field => f.write_str("the ring has no place for one more kind of operation"),
            Self::Pool(cause) => write!(f, "no memory for the windows: {cause}"),
        }
    }
}

impl error::Error for Miss {}
