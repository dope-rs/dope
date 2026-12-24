use crate::kernel;

/// why a datagram did not leave
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Packet {
    Large(kernel::Error),
    Rejected(kernel::Error),
    Denied(kernel::Error),
    Device(kernel::Error),
    Failed(kernel::Error),
}

impl From<kernel::Error> for Packet {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::EMSGSIZE => Self::Large(code),
            kernel::Error::EINVAL => Self::Rejected(code),
            kernel::Error::EACCES | kernel::Error::EPERM => Self::Denied(code),
            kernel::Error::EIO => Self::Device(code),
            _ => Self::Failed(code),
        }
    }
}
