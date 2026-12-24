use crate::kernel;
use std::{error, fmt, num};

/// why a directory cannot be watched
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

/// the number of a watched directory, never reused
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Dir(num::NonZeroU32);

/// what happened to a name in a directory, or to the directory itself
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change<'a> {
    Name(Dir, &'a [u8]),
    /// no longer watched
    Gone(Dir),
    /// the queue overflowed, some changes are lost
    Lost,
}

impl From<num::NonZeroU32> for Dir {
    fn from(number: num::NonZeroU32) -> Self {
        Self(number)
    }
}

impl From<Dir> for num::NonZeroU32 {
    fn from(dir: Dir) -> Self {
        dir.0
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
