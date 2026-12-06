use std::{convert::Infallible, mem, os::fd};

use dope_sys::io::{
    file::{self, File as _, Mode, Open},
    request,
};
use o3::{
    base::marker::ThreadBound,
    buffer::bytes::{
        self,
        bounded::{self, MAX},
    },
};

use crate::{Backend, file::Options};

/// A file request retaining its exact descriptor and buffer borrows.
#[repr(transparent)]
pub struct Request<'a>(State<'a>, ThreadBound);

impl<'a> Request<'a> {
    pub fn watch(watch: &'a Infallible, _: bounded::Value<&'a mut [mem::MaybeUninit<u8>]>) -> Self {
        match *watch {}
    }
}

enum State<'a> {
    Open {
        dir: fd::BorrowedFd<'a>,
        path: &'a std::ffi::CStr,
        options: &'a Options,
    },
    Metadata {
        file: fd::BorrowedFd<'a>,
        output: &'a mut crate::raw::Metadata,
    },
    Read {
        file: fd::BorrowedFd<'a>,
        output: bounded::Value<&'a mut [mem::MaybeUninit<u8>]>,
        offset: file::Offset,
    },
    Write {
        file: fd::BorrowedFd<'a>,
        input: bytes::Prefix<'a, MAX>,
        offset: file::Offset,
    },
    Sync {
        file: fd::BorrowedFd<'a>,
        mode: file::Sync,
    },
    Rename {
        dir: fd::BorrowedFd<'a>,
        old: &'a std::ffi::CStr,
        new: &'a std::ffi::CStr,
    },
    Unlink {
        dir: fd::BorrowedFd<'a>,
        name: &'a std::ffi::CStr,
    },
}

impl<'a> request::Request<'a> for Request<'a> {
    type Buffer = bytes::Prefix<'a, MAX>;
    type Options = Options;
    type Metadata = crate::raw::Metadata;

    fn options<const NO_SYMLINKS: bool>(flags: Open, mode: Mode) -> Self::Options {
        let flags = if NO_SYMLINKS {
            flags | Open::from_raw(libc::O_NOFOLLOW_ANY)
        } else {
            flags
        };
        Options { flags, mode }
    }

    fn open(dir: fd::BorrowedFd<'a>, path: &'a std::ffi::CStr, options: &'a Self::Options) -> Self {
        Self(State::Open { dir, path, options }, ThreadBound::NEW)
    }

    fn metadata(file: fd::BorrowedFd<'a>, output: &'a mut Self::Metadata) -> Self {
        Self(State::Metadata { file, output }, ThreadBound::NEW)
    }

    fn write(file: fd::BorrowedFd<'a>, input: Self::Buffer, offset: file::Offset) -> Self {
        Self(
            State::Write {
                file,
                input,
                offset,
            },
            ThreadBound::NEW,
        )
    }

    fn read(
        file: fd::BorrowedFd<'a>,
        output: bounded::Value<&'a mut [mem::MaybeUninit<u8>]>,
        offset: file::Offset,
    ) -> Self {
        Self(
            State::Read {
                file,
                output,
                offset,
            },
            ThreadBound::NEW,
        )
    }

    fn sync(file: fd::BorrowedFd<'a>, mode: file::Sync) -> Self {
        Self(State::Sync { file, mode }, ThreadBound::NEW)
    }

    fn rename(dir: fd::BorrowedFd<'a>, old: &'a std::ffi::CStr, new: &'a std::ffi::CStr) -> Self {
        Self(State::Rename { dir, old, new }, ThreadBound::NEW)
    }

    fn unlink(dir: fd::BorrowedFd<'a>, name: &'a std::ffi::CStr) -> Self {
        Self(State::Unlink { dir, name }, ThreadBound::NEW)
    }
}

impl Request<'_> {
    pub(crate) fn execute<C: request::Complete>(self, done: C) -> C::Output {
        let result = match self.0 {
            State::Open { dir, path, options } => {
                return done.opened(Backend::open_at(dir, path, options.flags, options.mode));
            }
            State::Metadata { file, output } => {
                Backend::metadata::<dope_sys::Errno>(file).map(|value| output.write(value))
            }
            State::Read {
                file,
                output,
                offset,
            } => {
                let result = offset
                    .read::<Backend, dope_sys::Errno>(file, output.into_inner())
                    .map(|read| bytes::Prefix::<MAX>::new(read).len());
                return done.read(result);
            }
            State::Write {
                file,
                input,
                offset,
            } => {
                let result = Backend::write_at(file, input, offset);
                return done.write(result);
            }
            State::Sync { file, mode } => match mode {
                file::Sync::Data => crate::raw::sync_data(file),
                file::Sync::All => Backend::sync(file),
            },
            State::Rename { dir, old, new } => Backend::rename_at(dir, old, new),
            State::Unlink { dir, name } => Backend::unlink_at(dir, name),
        };
        done.sync(result)
    }
}

const _: () = {
    assert!(mem::size_of::<Request<'_>>() == 5 * mem::size_of::<usize>());
    assert!(mem::align_of::<Request<'_>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Request<'_>>>() == mem::size_of::<Request<'_>>());
};
