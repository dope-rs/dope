use std::os::fd::{AsRawFd as _, BorrowedFd, OwnedFd};

use o3::{
    alloc,
    buffer::{bytes::bounded::Value, write},
};

use crate::{
    Count, Errno,
    io::fd::sealed::{fstat, read},
};

mod kind;
pub mod metadata;
mod mode;
pub mod native;
mod open;
mod sealed;
mod sync;
pub mod watch;

pub use kind::Kind;
pub use mode::Mode;
pub use open::Open;
pub use sealed::complete::Complete;
pub use sealed::offset::Offset;
pub use sync::Sync;

use metadata::Metadata;

const _: () = assert!(libc::off_t::MAX as u64 == i64::MAX as u64);

/// A native directory stream whose descriptor and buffered entries have one owner.
#[repr(transparent)]
pub struct Dir<S: native::Dir>(S::Stream);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenError<E> {
    Syscall(E),
    Allocation(alloc::Exhausted),
}

impl<S: File> Dir<S> {
    pub fn open<E: From<Errno>>(path: &std::ffi::CStr) -> Result<Self, OpenError<E>> {
        S::open_dir(path).map(Self)
    }

    pub fn entries(&mut self) -> (BorrowedFd<'_>, Entries<'_, S>) {
        let (file, cursor) = S::entries(&mut self.0);
        (file, Entries(cursor))
    }
}

#[repr(transparent)]
pub struct Entries<'a, S: native::Dir>(S::Cursor<'a>);

/// One name and the file kind already supplied by its native directory record.
#[derive(Clone, Copy, Debug)]
pub struct Entry<'a> {
    pub name: &'a std::ffi::CStr,
    pub kind: Option<Kind>,
}

impl<S: native::Dir> Entries<'_, S> {
    /// The next read requires the previous name's borrow to end.
    pub fn try_next(&mut self) -> Result<Option<Entry<'_>>, Errno> {
        S::next(&mut self.0)
    }
}

/// Native file operations and retained storage.
pub trait File: native::Dir {
    type Options;
    type Metadata: Copy;
    fn open<E: From<Errno>>(path: &std::ffi::CStr, flags: Open, mode: Mode) -> Result<OwnedFd, E> {
        sealed::open::<Self, E>(None, path, flags, mode)
    }

    fn metadata<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<Metadata, E> {
        fstat::<Self, E, _>(file.as_raw_fd())
    }

    fn stat<E: From<Errno>>(path: &std::ffi::CStr) -> Result<Metadata, E> {
        sealed::stat::<Self, E, false>(None, path)
    }

    fn mkdir<E: From<Errno>>(path: &std::ffi::CStr, mode: Mode) -> Result<(), E> {
        sealed::mkdir::<Self, E>(path, mode)
    }

    /// Classifies the named entry itself while retaining its parent directory.
    fn metadata_at<E: From<Errno>>(
        dir: Option<BorrowedFd<'_>>,
        name: &std::ffi::CStr,
    ) -> Result<Metadata, E> {
        sealed::stat::<Self, E, true>(dir, name)
    }

    fn unlink<E: From<Errno>>(path: &std::ffi::CStr) -> Result<(), E> {
        sealed::unlink_at::<Self, E>(None, path, 0)
    }

    fn rename<E: From<Errno>>(from: &std::ffi::CStr, to: &std::ffi::CStr) -> Result<(), E> {
        sealed::rename::<Self, E>(None, from, to)
    }

    /// Attempts an exclusive advisory lock without waiting for its current owner.
    fn try_lock<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<(), E> {
        sealed::try_lock::<Self, E>(file)
    }

    fn sync<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<(), E> {
        sealed::sync::<Self, E>(file)
    }

    fn truncate<E: From<Errno>>(file: BorrowedFd<'_>, len: i64) -> Result<(), E> {
        sealed::truncate::<Self, E>(file, len)
    }

    fn unlink_at<E: From<Errno>>(dir: BorrowedFd<'_>, name: &std::ffi::CStr) -> Result<(), E> {
        sealed::unlink_at::<Self, E>(Some(dir), name, 0)
    }

    fn rmdir_at<E: From<Errno>>(
        dir: Option<BorrowedFd<'_>>,
        name: &std::ffi::CStr,
    ) -> Result<(), E> {
        sealed::unlink_at::<Self, E>(dir, name, libc::AT_REMOVEDIR)
    }

    fn open_at<E: From<Errno>>(
        dir: BorrowedFd<'_>,
        name: &std::ffi::CStr,
        flags: Open,
        mode: Mode,
    ) -> Result<OwnedFd, E> {
        sealed::open::<Self, E>(Some(dir), name, flags, mode)
    }

    fn rename_at<E: From<Errno>>(
        dir: BorrowedFd<'_>,
        old: &std::ffi::CStr,
        new: &std::ffi::CStr,
    ) -> Result<(), E> {
        sealed::rename::<Self, E>(Some(dir), old, new)
    }

    /// Reads one prefix without changing the descriptor's current position.
    fn read_at<'a, E: From<Errno>>(
        file: BorrowedFd<'_>,
        output: &'a mut [u8],
        offset: Offset,
    ) -> Result<&'a mut [u8], E> {
        read(
            file.as_raw_fd(),
            write::raw::Slice::new(output),
            Some(offset),
        )
    }

    fn write_at<E: From<Errno>>(
        file: BorrowedFd<'_>,
        input: Value<&[u8]>,
        offset: Offset,
    ) -> Result<Count, E> {
        sealed::write_at::<Self, E>(file, input, offset)
    }
}
