use crate::kernel;

/// why a receive brought nothing
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Inbound {
    Empty(kernel::Error),
    Failed(kernel::Error),
}

impl From<kernel::Error> for Inbound {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::ENOBUFS => Self::Empty(code),
            _ => Self::Failed(code),
        }
    }
}
