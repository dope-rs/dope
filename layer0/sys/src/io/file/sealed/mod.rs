pub(super) mod complete;

use std::{
    borrow::BorrowMut,
    mem::MaybeUninit,
    os::fd::{AsRawFd, BorrowedFd, FromRawFd as _, OwnedFd, RawFd},
};

use o3::buffer::{bytes::bounded::Value, storage, write};

use crate::{Errno, engine::admit::Issued, io, kernel};
use io::file::{self, metadata::Metadata};
use kernel::errno;

pub(super) fn records(receipt: Issued<(), (), &[u8]>) -> storage::raw::Tagged<'_, 4, 12, 16> {
    let ((), (), bytes) = receipt.into_parts();
    unsafe { storage::raw::Tagged::new(bytes) }
}

pub(super) fn parent(dir: Option<BorrowedFd<'_>>) -> RawFd {
    dir.as_ref().map_or(libc::AT_FDCWD, AsRawFd::as_raw_fd)
}

pub(super) fn unlink_at<S: errno::Source + ?Sized, E: From<Errno>>(
    dir: Option<BorrowedFd<'_>>,
    path: &std::ffi::CStr,
    flags: libc::c_int,
) -> Result<(), E> {
    // SAFETY: both calls borrow the terminated path and any supplied parent through their status.
    unsafe {
        let result = match (dir, flags) {
            (None, 0) => libc::unlink(path.as_ptr()),
            (dir, flags) => libc::unlinkat(parent(dir), path.as_ptr(), flags),
        };
        kernel::raw::Status::new(result).try_zero::<S, E>()
    }
}

pub(super) fn open<S: errno::Source + ?Sized, E: From<Errno>>(
    parent: Option<BorrowedFd<'_>>,
    path: &std::ffi::CStr,
    flags: file::Open,
    mode: file::Mode,
) -> Result<OwnedFd, E> {
    let flags = flags.raw();
    let mode = mode.raw() as libc::mode_t as libc::c_uint;
    // SAFETY: the terminated path and optional parent stay borrowed; success transfers the new descriptor.
    unsafe {
        let result = match parent {
            Some(dir) => libc::openat(dir.as_raw_fd(), path.as_ptr(), flags, mode),
            None => libc::open(path.as_ptr(), flags, mode),
        };
        let value = kernel::raw::Status::new(result).try_value::<S, E>()?;
        Ok(OwnedFd::from_raw_fd(value.get()))
    }
}

pub(super) fn stat<S: errno::Source + ?Sized, E: From<Errno>, const NO_FOLLOW: bool>(
    dir: Option<BorrowedFd<'_>>,
    path: &std::ffi::CStr,
) -> Result<Metadata, E> {
    let mut output = MaybeUninit::uninit();
    // SAFETY: each call borrows the path and initializes this output only on success.
    unsafe {
        let result = if NO_FOLLOW {
            libc::fstatat(
                parent(dir),
                path.as_ptr(),
                output.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } else {
            libc::stat(path.as_ptr(), output.as_mut_ptr())
        };
        kernel::raw::Status::new(result).try_zero::<S, E>()?;
        Ok(Metadata::from(output.assume_init_ref()))
    }
}

pub(super) fn rename<S: errno::Source + ?Sized, E: From<Errno>>(
    dir: Option<BorrowedFd<'_>>,
    old: &std::ffi::CStr,
    new: &std::ffi::CStr,
) -> Result<(), E> {
    // SAFETY: both terminated names and the common parent, when present, outlive the call.
    unsafe {
        let result = match dir {
            Some(dir) => {
                libc::renameat(dir.as_raw_fd(), old.as_ptr(), dir.as_raw_fd(), new.as_ptr())
            }
            None => libc::rename(old.as_ptr(), new.as_ptr()),
        };
        kernel::raw::Status::new(result).try_zero::<S, E>()
    }
}

pub(super) fn read<'a, E: From<Errno>>(
    file: BorrowedFd<'_>,
    mut output: write::raw::Slice<'a, impl BorrowMut<usize>>,
    offset: file::Offset,
) -> Result<&'a mut [u8], E> {
    unsafe {
        let (len, spare) = output.spare_parts();
        let raw = libc::pread(
            file.as_raw_fd(),
            spare.as_mut_ptr().cast(),
            spare.len(),
            offset.get() as libc::off_t,
        );
        *len += kernel::raw::Status::try_size::<E>(raw)?;
    }
    Ok(output.into_mut())
}

pub(super) fn read_count<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
    output: Value<&mut write::Output>,
    offset: file::Offset,
) -> Result<kernel::raw::Count, E> {
    use kernel::raw::Status;

    let output = output.into_inner();
    unsafe {
        let count = libc::pread(
            file.as_raw_fd(),
            output.as_mut_ptr().cast(),
            output.len(),
            offset.get() as libc::off_t,
        );
        Status::from_count(count).try_count::<S, E>()
    }
}

pub(super) fn mkdir<S: errno::Source + ?Sized, E: From<Errno>>(
    path: &std::ffi::CStr,
    mode: file::Mode,
) -> Result<(), E> {
    // SAFETY: the path is terminated and remains borrowed through the native result.
    unsafe {
        kernel::raw::Status::new(libc::mkdir(path.as_ptr(), mode.raw() as libc::mode_t))
            .try_zero::<S, E>()
    }
}

pub(super) fn try_lock<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
) -> Result<(), E> {
    // SAFETY: this nonblocking exclusive admission borrows the descriptor and captures the exact errno.
    unsafe {
        kernel::raw::Status::new(libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB))
            .try_zero::<S, E>()
    }
}

pub(super) fn sync<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
) -> Result<(), E> {
    // SAFETY: fsync borrows the descriptor and returns zero or -1 with errno.
    unsafe { kernel::raw::Status::new(libc::fsync(file.as_raw_fd())).try_zero::<S, E>() }
}

pub(super) fn truncate<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
    len: i64,
) -> Result<(), E> {
    // SAFETY: ftruncate borrows the descriptor and returns zero or -1 with errno.
    unsafe { kernel::raw::Status::new(libc::ftruncate(file.as_raw_fd(), len)).try_zero::<S, E>() }
}

pub(super) fn write_at<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
    input: Value<&[u8]>,
    offset: file::Offset,
) -> Result<kernel::raw::Count, E> {
    let input = input.as_slice();
    // SAFETY: the admitted input bounds a completed write to i32::MAX and the offset fits off_t.
    unsafe {
        let count = libc::pwrite(
            file.as_raw_fd(),
            input.as_ptr().cast(),
            input.len(),
            offset.get() as libc::off_t,
        );
        kernel::raw::Status::from_count(count).try_count::<S, E>()
    }
}
