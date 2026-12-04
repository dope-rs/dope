use crate::link::egress;
use o3::{
    base::num::bounded::Overflow,
    buffer::{bytes::bounded, storage},
};

/// Exact failure of the first payload geometry check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Empty(storage::Zero),
    Transfer(Overflow<{ bounded::MAX as u32 }>),
    Resident(egress::ResidentOut),
}

impl From<Error> for egress::Rejection {
    fn from(cause: Error) -> Self {
        match cause {
            Error::Empty(cause) => Self::Empty(cause),
            Error::Transfer(cause) => Self::Transfer(cause),
            Error::Resident(cause) => Self::Resident(cause),
        }
    }
}
