use std::{
    mem::MaybeUninit,
    os::fd::{self, FromRawFd as _, IntoRawFd as _, OwnedFd},
};

use crate::{Errno, kernel};
use kernel::errno;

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

pub(super) fn try_limit<S: errno::Source + ?Sized>() -> Result<(libc::rlim_t, libc::rlim_t), Errno>
{
    let mut limit = MaybeUninit::uninit();
    // SAFETY: getrlimit initializes both fields on success and leaves errno on failure.
    let limit = unsafe {
        let status = libc::getrlimit(libc::RLIMIT_NOFILE, limit.as_mut_ptr());
        kernel::raw::Status::new(status).try_zero::<S, Errno>()?;
        limit.assume_init()
    };
    Ok((limit.rlim_cur, limit.rlim_max))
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
        let value = kernel::raw::Status::new(result).try_value::<S, E>()?;
        Ok(OwnedFd::from_raw_fd(value.get()))
    }
}

pub(super) fn read<E: From<Errno>>(file: fd::RawFd, output: &mut [u8]) -> Result<&mut [u8], E> {
    // SAFETY: read initializes at most this exclusive output extent or sets errno.
    unsafe {
        let raw = libc::read(file, output.as_mut_ptr().cast(), output.len());
        let count = kernel::raw::Status::try_size::<E>(raw)?;
        Ok(output.get_unchecked_mut(..count))
    }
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
            if SET {
                let status = libc::fcntl(file, F::WRITE, flags);
                kernel::raw::Status::new(status)
                    .try_zero::<S, Errno>()
                    .and(Ok(0))
            } else {
                let status = libc::fcntl(file, F::READ);
                kernel::raw::Status::new(status)
                    .try_value::<S, Errno>()
                    .map(kernel::Value::get)
            }
        };
        match result {
            Err(error) if RETRY && error.is_intr() => continue,
            result => return result,
        }
    }
}
