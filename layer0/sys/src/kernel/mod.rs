use std::{fmt, task};

mod error;
pub mod raw;
pub(crate) mod sealed;

pub use error::Error;

/// exhausted descriptor or memory resources
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Resource(Error);

impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

pub(crate) fn pending<T>(outcome: Result<T, Error>) -> task::Poll<Result<T, Error>> {
    match outcome {
        Err(Error::EINTR) => task::Poll::Pending,
        done => task::Poll::Ready(done),
    }
}
