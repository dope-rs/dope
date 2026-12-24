use crate::kernel;

/// why an accept failed, and whether to retry
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    Retry(kernel::Error),
    Rejected(kernel::Error),
    Resource(kernel::Resource),
    Native(kernel::Error),
}

impl From<kernel::Error> for Failure {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::EINVAL => Self::Rejected(code),
            kernel::Error::EAGAIN | kernel::Error::ECONNABORTED => Self::Retry(code),
            _ if code.is_retry() => Self::Retry(code),
            _ => match code.assess() {
                Err(resource) => Self::Resource(resource),
                Ok(error) => Self::Native(error),
            },
        }
    }
}
