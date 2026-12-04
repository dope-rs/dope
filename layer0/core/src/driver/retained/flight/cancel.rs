use dope_sys::engine::admit;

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
