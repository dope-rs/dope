use crate::kernel;

/// why a send took nothing
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Transfer {
    Closed(kernel::Error),
    Failed(kernel::Error),
}

impl From<kernel::Error> for Transfer {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::EPIPE | kernel::Error::ECONNRESET => Self::Closed(code),
            _ => Self::Failed(code),
        }
    }
}
