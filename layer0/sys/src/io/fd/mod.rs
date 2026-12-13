use std::{
    mem::MaybeUninit,
    os::fd::{AsRawFd, BorrowedFd, OwnedFd, RawFd},
};

use o3::buffer::write;

use crate::{Errno, io::file::metadata, kernel::errno};

pub(in crate::io) mod sealed;

pub const NOFILE: u8 = libc::RLIMIT_NOFILE as u8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i32)]
pub enum Output {
    Stdout = libc::STDOUT_FILENO,
    Stderr = libc::STDERR_FILENO,
}

impl Output {
    pub fn metadata<S: errno::Source, E: From<Errno>>(self) -> Result<metadata::Metadata, E> {
        sealed::fstat::<S, E, _>(self as RawFd)
    }

    pub fn duplicate<S: errno::Source, E: From<Errno>>(self, min: RawFd) -> Result<OwnedFd, E> {
        sealed::duplicate::<S, E>(self as RawFd, min)
    }
}

pub trait Flags: Sized {
    const READ: libc::c_int;
    const WRITE: libc::c_int;
    const BIT: libc::c_int;
    fn failure<const SET: bool>(error: Errno) -> Self;
}

/// Native descriptor operations using the calling thread's exact error slot.
pub trait Fd: errno::Source {
    fn try_limit<const RESOURCE: u8>() -> Result<libc::rlimit, Errno> {
        const { assert!(RESOURCE == NOFILE || RESOURCE == libc::RLIMIT_FSIZE as u8) };
        sealed::try_limit::<Self, RESOURCE>()
    }

    /// Adds a descriptor flag, retrying only each interrupted native attempt.
    fn update<E: Flags>(file: BorrowedFd<'_>) -> Result<(), E> {
        update::<Self, E, true, true>(file)
    }

    /// Removes one descriptor flag, preserving all other native flags.
    fn remove<E: Flags>(file: BorrowedFd<'_>) -> Result<(), E> {
        update::<Self, E, true, false>(file)
    }

    /// Adds a descriptor flag with one get attempt followed by one set attempt.
    fn try_update<E: Flags>(file: BorrowedFd<'_>) -> Result<(), E> {
        update::<Self, E, false, true>(file)
    }

    /// Consumes descriptor ownership through one native close attempt.
    /// The returned errno is observable; ownership is never issued for a retry.
    fn close<E: From<Errno>>(file: OwnedFd) -> Result<(), E> {
        sealed::close::<Self, E>(file)
    }

    fn status<E: From<Errno>>(file: impl AsRawFd) -> Result<metadata::Status, E> {
        sealed::fstat::<Self, E, _>(file.as_raw_fd())
    }

    fn flags<F: Flags>(file: impl AsRawFd) -> Result<libc::c_int, Errno> {
        sealed::flags::<Self, F, false, false>(file.as_raw_fd(), 0)
    }

    fn identity<E: From<Errno>>(file: RawFd) -> Result<metadata::Identity, E> {
        sealed::fstat::<Self, E, metadata::Metadata>(file).map(metadata::Metadata::identity)
    }

    fn duplicate<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<OwnedFd, E> {
        sealed::duplicate::<Self, E>(file.as_raw_fd(), 0)
    }

    fn set<const COMMAND: libc::c_int, E: From<Errno>>(
        file: BorrowedFd<'_>,
        flags: libc::c_int,
    ) -> Result<(), E> {
        set::<Self, E, COMMAND, false>(file, flags)
    }

    /// Applies scalar descriptor flags, retrying only interrupted attempts.
    fn set_retry<const COMMAND: libc::c_int, E: From<Errno>>(
        file: BorrowedFd<'_>,
        flags: libc::c_int,
    ) -> Result<(), E> {
        set::<Self, E, COMMAND, true>(file, flags)
    }
    fn read<'a, E: From<Errno>>(
        file: BorrowedFd<'_>,
        output: &'a mut [u8],
    ) -> Result<&'a mut [u8], E> {
        sealed::read(file.as_raw_fd(), write::raw::Slice::new(output), None)
    }

    fn read_stdin<E: From<Errno>>(output: &mut [u8]) -> Result<&mut [u8], E> {
        sealed::read(libc::STDIN_FILENO, write::raw::Slice::new(output), None)
    }

    fn read_uninit<'a>(
        file: BorrowedFd<'_>,
        output: &'a mut [MaybeUninit<u8>],
    ) -> Result<&'a mut [u8], Errno> {
        sealed::read(file.as_raw_fd(), write::raw::Slice::uninit(output), None)
    }

    fn write<'a, E: From<Errno>>(file: BorrowedFd<'_>, input: &'a [u8]) -> Result<&'a [u8], E> {
        sealed::write::<E>(file.as_raw_fd(), input)
    }
}

impl<S: errno::Source> Fd for S {}

fn update<S: Fd + ?Sized, E: Flags, const RETRY: bool, const ENABLED: bool>(
    file: BorrowedFd<'_>,
) -> Result<(), E> {
    let file = file.as_raw_fd();
    let flags = sealed::flags::<S, E, false, RETRY>(file, 0).map_err(E::failure::<false>)?;
    let flags = if ENABLED {
        flags | E::BIT
    } else {
        flags & !E::BIT
    };
    sealed::flags::<S, E, true, RETRY>(file, flags).map_err(E::failure::<true>)?;
    Ok(())
}

fn set<S: Fd + ?Sized, E: From<Errno>, const COMMAND: libc::c_int, const RETRY: bool>(
    file: BorrowedFd<'_>,
    flags: libc::c_int,
) -> Result<(), E> {
    const { assert!(COMMAND == libc::F_SETFD || COMMAND == libc::F_SETFL) };
    if COMMAND == libc::F_SETFD {
        sealed::flags::<S, crate::Cloexec, true, RETRY>(file.as_raw_fd(), flags)?;
    } else {
        sealed::flags::<S, crate::Nonblock, true, RETRY>(file.as_raw_fd(), flags)?;
    }
    Ok(())
}
