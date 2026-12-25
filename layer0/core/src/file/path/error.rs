use std::{error, fmt};

/// why this is not a relative path
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Empty,
    Parent {
        offset: usize,
    },
    Dot {
        length: usize,
    },
    Part {
        offset: usize,
        length: usize,
        limit: usize,
    },
    Nul {
        position: usize,
    },
    /// a character that is not allowed
    Letter {
        offset: usize,
    },
    /// a name that begins with a dot
    Hidden {
        offset: usize,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("a name in the path is empty"),
            Self::Parent { .. } => f.write_str("`..` leads out of the folder"),
            Self::Dot { .. } => f.write_str("`.` is no name"),
            Self::Part { length, limit, .. } => {
                write!(f, "a name of {length} letters, {limit} are the most")
            }
            Self::Nul { position } => write!(f, "a zero behind {position} letters of the path"),
            Self::Letter { offset } => {
                write!(f, "a letter that no name has behind {offset} of the path")
            }
            Self::Hidden { .. } => f.write_str("a name begins with a dot"),
        }
    }
}

impl error::Error for Error {}
