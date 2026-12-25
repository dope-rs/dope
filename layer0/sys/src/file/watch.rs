use crate::kernel;
use std::{error, fmt, num};

/// why nobody tells of a folder or file
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Platform,
    /// the number of a file system that does not report every change
    Foreign(u32),
    Resource(kernel::Resource),
    Full(kernel::Error),
    Kind(kernel::Error),
    Native(kernel::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Platform => f.write_str("this system reports no changes of files"),
            Self::Foreign(kind) => write!(
                f,
                "file system {kind:#x} does not report every change; ext4, xfs, btrfs, tmpfs, \
                 overlay, f2fs, zfs and bcachefs do"
            ),
            Self::Resource(cause) => write!(
                f,
                "no inotify instance is left (fs.inotify.max_user_instances): {cause}"
            ),
            Self::Full(_) => f.write_str("no inotify watch is left (fs.inotify.max_user_watches)"),
            Self::Kind(cause) | Self::Native(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Error {}

/// what the kernel is asked to tell of
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// a folder: each name in it that leads elsewhere now, and who may open it
    Dir,
    /// a file: one word when its bytes or facts change, through whatever name
    File,
}

/// the number of a folder or file that is told of, never reused
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Mark(num::NonZeroU32);

/// what happened to a name in a folder, or to the one itself that has the mark
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change<'a> {
    Name(Mark, &'a [u8]),
    /// it is not what it was, or nobody tells of it any more
    Own(Mark),
    /// the queue overflowed, some changes are lost
    Lost,
}

impl From<num::NonZeroU32> for Mark {
    fn from(number: num::NonZeroU32) -> Self {
        Self(number)
    }
}

impl From<Mark> for num::NonZeroU32 {
    fn from(mark: Mark) -> Self {
        mark.0
    }
}

impl From<kernel::Error> for Error {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::ENOTDIR => Self::Kind(code),
            kernel::Error::ENOSPC => Self::Full(code),
            _ => match code.assess() {
                Ok(error) => Self::Native(error),
                Err(error) => Self::Resource(error),
            },
        }
    }
}
