use dope_sys::engine::admit;

use crate::driver::{result::poll, retained::flight};

pub enum Outcome {
    Submitted,
    Queued,
    Completed,
    Deferred,
}

impl<E> TryFrom<Result<admit::Cancelled, admit::Error<E>>> for Outcome {
    type Error = E;

    fn try_from(value: Result<admit::Cancelled, admit::Error<E>>) -> Result<Self, E> {
        match value {
            Ok(admit::Cancelled::Submitted) => Ok(Self::Submitted),
            Ok(admit::Cancelled::Queued) => Ok(Self::Queued),
            Ok(admit::Cancelled::Completed) => Ok(Self::Completed),
            Err(admit::Error::Full(_)) => Ok(Self::Deferred),
            Err(admit::Error::Rejected(error)) => Err(error),
        }
    }
}

/// Exact rejection of the selected flight before native cancellation commitment.
pub type Failure =
    <crate::Backend as admit::Native>::Error<(flight::Echo, admit::Cause<poll::Cause>)>;

/// Capacity and native-state failures retain different recovery requirements.
pub type Error = admit::Error<Failure>;
