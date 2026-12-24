use crate::kernel;

mod kind;
pub mod poll;
mod sealed;

pub use kind::Kind;
pub use sealed::{
    offset::{Offset, Overflow},
    output::{Output, Print},
    status::{Identity, Status},
    streams::{Read, Write},
};

/// writes to a stream without waiting for its reader
pub trait Offer {
    fn offer(output: Output, input: &[u8]) -> Result<usize, kernel::Error> {
        output.offer(input)
    }
}

/// why no bytes were moved
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Transfer {
    Pending(kernel::Error),
    Failed(kernel::Error),
}

impl From<kernel::Error> for Transfer {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::EAGAIN => Self::Pending(code),
            _ => Self::Failed(code),
        }
    }
}

impl From<Transfer> for kernel::Error {
    fn from(error: Transfer) -> Self {
        match error {
            Transfer::Pending(cause) | Transfer::Failed(cause) => cause,
        }
    }
}
