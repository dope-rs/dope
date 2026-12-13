use std::{
    borrow::BorrowMut,
    mem::MaybeUninit,
    os::fd::{self, IntoRawFd as _, OwnedFd},
};

use crate::{Errno, io::file::Offset, kernel};
use kernel::errno;
use o3::buffer::write;

pub(in crate::io) fn fstat<S: errno::Source + ?Sized, E: From<Errno>, M>(
    file: fd::RawFd,
) -> Result<M, E>
where
    M: for<'a> From<&'a libc::stat>,
{
    let mut output = MaybeUninit::uninit();
    // SAFETY: only a successful fstat initializes this destination.
    unsafe {
        kernel::raw::Status::new(libc::fstat(file, output.as_mut_ptr())).try_zero::<S, E>()?;
        Ok(M::from(output.assume_init_ref()))
    }
}

pub(super) fn try_limit<S: errno::Source + ?Sized, const RESOURCE: u8>()
-> Result<libc::rlimit, Errno> {
    let mut limit = MaybeUninit::uninit();
    // SAFETY: getrlimit initializes both fields on success and leaves errno on failure.
    unsafe {
        let status = libc::getrlimit(RESOURCE.into(), limit.as_mut_ptr());
        kernel::raw::Status::new(status).try_zero::<S, Errno>()?;
        Ok(limit.assume_init())
    }
}

pub(super) fn close<S: errno::Source + ?Sized, E: From<Errno>>(file: OwnedFd) -> Result<(), E> {
    // SAFETY: close takes this descriptor once and reports zero or -1 with errno.
    unsafe { kernel::raw::Status::new(libc::close(file.into_raw_fd())).try_zero::<S, E>() }
}

pub(super) fn duplicate<S: errno::Source + ?Sized, E: From<Errno>>(
    file: fd::RawFd,
    min: fd::RawFd,
) -> Result<OwnedFd, E> {
    // SAFETY: this command returns a fresh descriptor or -1 with errno.
    unsafe {
        let result = libc::fcntl(file, libc::F_DUPFD_CLOEXEC, min);
        kernel::raw::Status::try_owned::<S, E>(result)
    }
}

pub(in crate::io) fn read<E: From<Errno>>(
    file: fd::RawFd,
    mut output: write::raw::Slice<'_, impl BorrowMut<usize>>,
    offset: Option<Offset>,
) -> Result<&mut [u8], E> {
    // SAFETY: read initializes at most this exclusive output extent or sets errno.
    unsafe {
        let (len, spare) = output.spare_parts();
        let bytes = spare.as_mut_ptr().cast();
        let raw = match offset {
            Some(at) => libc::pread(file, bytes, spare.len(), at.get() as libc::off_t),
            None => libc::read(file, bytes, spare.len()),
        };
        *len += kernel::raw::Status::try_size::<E>(raw)?;
    }
    Ok(output.into_mut())
}

pub(super) fn write<E: From<Errno>>(file: fd::RawFd, input: &[u8]) -> Result<&[u8], E> {
    // SAFETY: write consumes at most this immutable input extent or sets errno.
    unsafe {
        let raw = libc::write(file, input.as_ptr().cast(), input.len());
        let count = kernel::raw::Status::try_size::<E>(raw)?;
        Ok(input.get_unchecked(..count))
    }
}

pub(super) fn flags<
    S: errno::Source + ?Sized,
    F: super::Flags,
    const SET: bool,
    const RETRY: bool,
>(
    file: fd::RawFd,
    flags: libc::c_int,
) -> Result<libc::c_int, Errno> {
    const {
        assert!(matches!(
            (F::READ, F::WRITE),
            (libc::F_GETFD, libc::F_SETFD) | (libc::F_GETFL, libc::F_SETFL)
        ));
    }
    loop {
        // SAFETY: set returns zero, get returns a scalar; each failure leaves errno.
        let result = unsafe {
            let status = if SET {
                libc::fcntl(file, F::WRITE, flags)
            } else {
                libc::fcntl(file, F::READ)
            };
            kernel::raw::Status::new(status).try_count::<S, Errno>()
        };
        match result {
            Ok(value) => return Ok(value.get().cast_signed()),
            Err(error) if RETRY && error.is_intr() => continue,
            Err(error) => return Err(error),
        }
    }
}
