use std::{
    mem::MaybeUninit,
    os::fd::{AsRawFd as _, BorrowedFd, OwnedFd},
    slice,
};

use o3::{
    alloc,
    base::num::bounded::{self, U64},
    buffer::bytes::{self, bounded::MAX},
};

use crate::{
    Errno,
    io::{self, fd, request::Request},
    kernel::{self, errno},
};

mod kind;
pub mod metadata;
mod mode;
mod open;
pub mod raw;
mod sync;
pub mod watch;

pub use kind::Kind;
pub use mode::Mode;
pub use open::Open;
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

    pub fn read<'a, S: kernel::raw::Source + ?Sized, E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
        output: &'a mut [MaybeUninit<u8>],
    ) -> Result<&'a mut [u8], E> {
        // SAFETY: pread initializes the completed prefix of the borrowed output,
        // or returns -1 with errno. The admitted offset fits off_t.
        unsafe {
            let result = libc::pread(
                file.as_raw_fd(),
                output.as_mut_ptr().cast(),
                output.len(),
                self.get() as libc::off_t,
            );
            Ok(io::raw::Buffer::try_native::<S, E>(output, result)?.assume_init_mut())
        }
    }
}

/// A native directory stream whose descriptor and buffered entries have one owner.
#[repr(transparent)]
pub struct Dir<S: raw::Directory>(S::Stream);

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
        let file = S::descriptor(&self.0);
        (
            // SAFETY: Directory preserves this descriptor until the stream is dropped,
            // and its mutable borrow excludes dropping the owner for both returned borrows.
            unsafe { BorrowedFd::borrow_raw(file.get()) },
            Entries(&mut self.0),
        )
    }
}

#[repr(transparent)]
pub struct Entries<'a, S: raw::Directory>(&'a mut S::Stream);

/// One name and the file kind already supplied by its native directory record.
#[derive(Clone, Copy, Debug)]
pub struct Entry<'a> {
    pub name: &'a std::ffi::CStr,
    pub kind: Option<Kind>,
}

impl<S: raw::Directory> Entries<'_, S> {
    /// The next read requires the previous name's borrow to end.
    pub fn try_next(&mut self) -> Result<Option<Entry<'_>>, Errno> {
        S::next(self.0)
    }
}

/// Selects native file requests while preserving every caller-owned borrow.
pub trait File: errno::Source + raw::Directory {
    type Options;
    type Metadata;
    type Request<'a>: Request<
            'a,
            Options = Self::Options,
            Metadata = Self::Metadata,
            Buffer = bytes::Prefix<'a, MAX>,
        >
    where
        Self: 'a;

    fn open<E: From<Errno>>(path: &std::ffi::CStr, flags: Open, mode: Mode) -> Result<OwnedFd, E> {
        // SAFETY: the terminated path and promoted mode are valid for open;
        // success transfers a new descriptor and failure preserves errno.
        unsafe {
            let result = libc::open(
                path.as_ptr(),
                flags.raw(),
                mode.raw() as libc::mode_t as libc::c_uint,
            );
            <OwnedFd as fd::raw::Adopt>::try_adopt::<Self, E>(result)
        }
    }

    fn metadata<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<Metadata, E> {
        let mut output = MaybeUninit::uninit();
        // SAFETY: fstat initializes this destination on zero or leaves this thread's errno on -1.
        unsafe {
            let result = libc::fstat(file.as_raw_fd(), output.as_mut_ptr());
            raw::metadata::<Self, E>(result, &output)
        }
    }

    fn stat<E: From<Errno>>(path: &std::ffi::CStr) -> Result<Metadata, E> {
        let mut output = MaybeUninit::uninit();
        // SAFETY: the path is terminated and stat initializes this output on success.
        unsafe {
            let result = libc::stat(path.as_ptr(), output.as_mut_ptr());
            raw::metadata::<Self, E>(result, &output)
        }
    }

    fn mkdir<E: From<Errno>>(path: &std::ffi::CStr, mode: Mode) -> Result<(), E> {
        // SAFETY: the terminated path stays borrowed; mkdir returns zero or -1.
        unsafe {
            io::raw::status::<Self, E>(libc::mkdir(path.as_ptr(), mode.raw() as libc::mode_t))
        }
    }

    /// Classifies the named entry itself while retaining its parent directory.
    fn metadata_at<E: From<Errno>>(
        dir: Option<BorrowedFd<'_>>,
        name: &std::ffi::CStr,
    ) -> Result<Metadata, E> {
        let mut output = MaybeUninit::uninit();
        // SAFETY: the borrowed parent and name select the entry without following its final link.
        unsafe {
            let result = libc::fstatat(
                raw::parent(dir),
                name.as_ptr(),
                output.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            );
            raw::metadata::<Self, E>(result, &output)
        }
    }

    fn unlink<E: From<Errno>>(path: &std::ffi::CStr) -> Result<(), E> {
        // SAFETY: path is terminated and retained; unlink returns zero or -1.
        unsafe { io::raw::status::<Self, E>(libc::unlink(path.as_ptr())) }
    }

    fn rename<E: From<Errno>>(from: &std::ffi::CStr, to: &std::ffi::CStr) -> Result<(), E> {
        // SAFETY: both terminated paths remain borrowed; rename returns zero or -1.
        unsafe { io::raw::status::<Self, E>(libc::rename(from.as_ptr(), to.as_ptr())) }
    }

    /// Attempts an exclusive advisory lock without waiting for its current owner.
    fn try_lock<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<(), E> {
        // SAFETY: the descriptor remains borrowed; nonblocking flock returns zero or -1.
        unsafe {
            io::raw::status::<Self, E>(libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB))
        }
    }

    fn sync<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<(), E> {
        // SAFETY: the descriptor remains borrowed; fsync returns zero or -1.
        unsafe { io::raw::status::<Self, E>(libc::fsync(file.as_raw_fd())) }
    }

    fn truncate<E: From<Errno>>(file: BorrowedFd<'_>, len: i64) -> Result<(), E> {
        // SAFETY: the descriptor remains borrowed; ftruncate returns zero or -1.
        unsafe { io::raw::status::<Self, E>(libc::ftruncate(file.as_raw_fd(), len)) }
    }

    fn unlink_at<E: From<Errno>>(dir: BorrowedFd<'_>, name: &std::ffi::CStr) -> Result<(), E> {
        raw::unlink_at::<Self, E>(Some(dir), name, 0)
    }

    fn rmdir_at<E: From<Errno>>(
        dir: Option<BorrowedFd<'_>>,
        name: &std::ffi::CStr,
    ) -> Result<(), E> {
        raw::unlink_at::<Self, E>(dir, name, libc::AT_REMOVEDIR)
    }

    fn open_at<E: From<Errno>>(
        dir: BorrowedFd<'_>,
        name: &std::ffi::CStr,
        flags: Open,
        mode: Mode,
    ) -> Result<OwnedFd, E> {
        // SAFETY: openat borrows the descriptor and terminated name;
        // success transfers a new descriptor and failure preserves errno.
        unsafe {
            let result = libc::openat(
                dir.as_raw_fd(),
                name.as_ptr(),
                flags.raw(),
                mode.raw() as libc::mode_t as libc::c_uint,
            );
            <OwnedFd as fd::raw::Adopt>::try_adopt::<Self, E>(result)
        }
    }

    fn rename_at<E: From<Errno>>(
        dir: BorrowedFd<'_>,
        old: &std::ffi::CStr,
        new: &std::ffi::CStr,
    ) -> Result<(), E> {
        // SAFETY: the descriptor and terminated names remain borrowed; renameat returns zero or -1.
        unsafe {
            io::raw::status::<Self, E>(libc::renameat(
                dir.as_raw_fd(),
                old.as_ptr(),
                dir.as_raw_fd(),
                new.as_ptr(),
            ))
        }
    }

    /// Reads one prefix without changing the descriptor's current position.
    fn read_at<'a, E: From<Errno>>(
        file: BorrowedFd<'_>,
        output: &'a mut [u8],
        offset: Offset,
    ) -> Result<&'a mut [u8], E> {
        // SAFETY: MaybeUninit preserves u8's layout; the exclusive loan is unchanged.
        let output = unsafe { slice::from_raw_parts_mut(output.as_mut_ptr().cast(), output.len()) };
        offset.read::<Self, E>(file, output)
    }

    fn write_at<E: From<Errno>>(
        file: BorrowedFd<'_>,
        input: bytes::Prefix<'_, MAX>,
        offset: Offset,
    ) -> Result<bounded::raw::U32<0, { MAX as u32 }>, E> {
        use kernel::raw::Status;

        let input = input.as_slice();
        // SAFETY: the offset fits off_t. This borrowed prefix limits a successful
        // write to i32::MAX, and failure returns -1 with the current errno.
        unsafe {
            let result = libc::pwrite(
                file.as_raw_fd(),
                input.as_ptr().cast(),
                input.len(),
                offset.get() as libc::off_t,
            );
            Ok(Status::from_count(result).try_count::<Self, E>()?.bounded())
        }
    }
}
