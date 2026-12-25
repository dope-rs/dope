use crate::kernel;

mod kind;
mod near;
mod rename;
mod sealed;
mod sync;
pub mod watch;

pub use kind::Kind;
pub use near::Near;
pub use rename::Rename;
pub use sealed::{
    base::Base,
    facts::{Facts, Identity},
    names::Names,
};
pub use sync::Sync;

pub const READ: libc::c_int = libc::O_RDONLY;
pub const WRITE: libc::c_int = libc::O_WRONLY;
pub const RDWR: libc::c_int = libc::O_RDWR;
pub const DIR: libc::c_int = libc::O_RDONLY | libc::O_DIRECTORY;
pub const APPEND: libc::c_int = libc::O_APPEND;
pub const CREATE: libc::c_int = libc::O_CREAT;
pub const EXCL: libc::c_int = libc::O_EXCL;
pub const NOFOLLOW: libc::c_int = libc::O_NOFOLLOW;
pub const NONBLOCK: libc::c_int = libc::O_NONBLOCK;
pub const CLOEXEC: libc::c_int = libc::O_CLOEXEC;

/// why a name could not be opened, made, linked or renamed
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Open {
    Exists(kernel::Error),
    Missing(kernel::Error),
    Kind(kernel::Error),
    Loop(kernel::Error),
    Long(kernel::Error),
    Denied(kernel::Error),
    Resource(kernel::Resource),
    Failed(kernel::Error),
}

/// why a name could not be found or removed
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    Missing(kernel::Error),
    Kind(kernel::Error),
    Loop(kernel::Error),
    Long(kernel::Error),
    Denied(kernel::Error),
    Resource(kernel::Resource),
    Failed(kernel::Error),
}

impl From<kernel::Error> for Lookup {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::ENOENT => Self::Missing(code),
            kernel::Error::ENOTDIR => Self::Kind(code),
            kernel::Error::ELOOP => Self::Loop(code),
            kernel::Error::ENAMETOOLONG => Self::Long(code),
            kernel::Error::EACCES | kernel::Error::EPERM => Self::Denied(code),
            _ => match code.assess() {
                Ok(cause) => Self::Failed(cause),
                Err(resource) => Self::Resource(resource),
            },
        }
    }
}

impl From<Lookup> for Open {
    fn from(error: Lookup) -> Self {
        match error {
            Lookup::Missing(e) => Self::Missing(e),
            Lookup::Kind(e) => Self::Kind(e),
            Lookup::Loop(e) => Self::Loop(e),
            Lookup::Long(e) => Self::Long(e),
            Lookup::Denied(e) => Self::Denied(e),
            Lookup::Resource(e) => Self::Resource(e),
            Lookup::Failed(e) => Self::Failed(e),
        }
    }
}

impl From<kernel::Error> for Open {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::EEXIST => Self::Exists(code),
            _ => Lookup::from(code).into(),
        }
    }
}

impl From<Open> for kernel::Error {
    fn from(error: Open) -> Self {
        match error {
            Open::Missing(e)
            | Open::Denied(e)
            | Open::Loop(e)
            | Open::Kind(e)
            | Open::Exists(e)
            | Open::Long(e)
            | Open::Failed(e) => e,
            Open::Resource(e) => e.into(),
        }
    }
}
