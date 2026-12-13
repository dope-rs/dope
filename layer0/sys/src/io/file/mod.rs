use std::os::fd::{AsRawFd as _, BorrowedFd, OwnedFd};

use o3::{
    alloc,
    base::num::bounded::{self, U64},
    buffer::{
        bytes::bounded::{MAX, Value},
        write,
    },
};

use crate::{Errno, io::fd::sealed::fstat, kernel::errno};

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
pub use sync::Sync;

use metadata::Metadata;

const _: () = assert!(libc::off_t::MAX as u64 == i64::MAX as u64);

/// An absolute file position, excluding native current-position sentinels.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Offset(U64<0, { i64::MAX as u64 }>);

impl Offset {
    pub const fn new(value: u64) -> Option<Self> {
        match U64::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    pub const fn clamp(value: u64) -> Self {
        Self(U64::clamp(value))
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Subtracts a byte count while retaining the admitted absolute range.
    pub const fn checked_sub(self, value: u64) -> Option<Self> {
        match self.0.checked_sub(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    pub fn read_spare<E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
        output: &mut Vec<u8>,
        limit: usize,
    ) -> Result<usize, E> {
        let mut stage = write::Reserved::from(output).into_staged();
        let view = write::raw::Slice::from((&mut stage, limit));
        sealed::read::<E>(file, view, self)?;
        Ok(stage.commit().len())
    }

    pub fn read_count<S: errno::Source + ?Sized, E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
        output: Value<&mut write::Output>,
    ) -> Result<bounded::raw::U32<0, { MAX as u32 }>, E> {
        Ok(sealed::read_count::<S, E>(file, output, self)?.bounded())
    }
}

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

    pub fn from_fd<E: From<Errno>>(file: OwnedFd) -> Result<Self, OpenError<E>> {
        S::from_fd(file).map(Self)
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
    type Metadata;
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
        sealed::read::<E>(file, write::raw::Slice::new(output), offset)
    }

    fn write_at<E: From<Errno>>(
        file: BorrowedFd<'_>,
        input: Value<&[u8]>,
        offset: Offset,
    ) -> Result<bounded::raw::U32<0, { MAX as u32 }>, E> {
        Ok(sealed::write_at::<Self, E>(file, input, offset)?.bounded())
    }
}
