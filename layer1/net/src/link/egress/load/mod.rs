use o3::buffer::{bytes::bounded::Overflow, storage};
use crate::link::egress;

/// Exact failure of the first payload geometry check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Empty(storage::Zero),
    Transfer(Overflow),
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
