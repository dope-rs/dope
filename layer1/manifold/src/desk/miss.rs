use dope_sys::kernel;
use std::{error, fmt};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Miss {
    Refused(kernel::Error),
    Long,
    Lost,
    /// no room for the answer
    Full,
}

impl fmt::Display for Miss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(cause) => cause.fmt(f),
            Self::Long => f.write_str("an answer was longer than it may be"),
            Self::Lost => f.write_str("the connection was lost"),
            Self::Full => f.write_str("there was no room for an answer"),
        }
    }
}

impl error::Error for Miss {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Refused(_) | Self::Lost | Self::Full => {
                use dope::Away;
                Some(&Away)
            }
            Self::Long => None,
        }
    }
}
