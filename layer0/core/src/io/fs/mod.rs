use std::{fs, marker, mem, os::fd};

use dope_sys::io::{fd::Fd as _, file, file::native};
use file::File as _;
use o3::{
    base::marker::ThreadBound,
    buffer::{self, bytes::bounded::Value, resident::Budget, storage},
    mem::{Lease, Rejected, Return, credit, lease::Open},
};

use crate::{
    Backend, Errno,
    io::{fs::metadata::Metadata, transfer},
};

mod dir;
mod len;
pub mod metadata;
pub mod open;
pub mod path;
mod submit;

pub use dir::Dir;
pub use len::Len;
pub(crate) use submit::{Grant, pending::Complete};
pub use submit::{
    Submit,
    open::OpenRequest,
    pending::{Batch, Directory, Inspect, InspectError, Pending, Scratch},
    request::{Request, Submitted},
};

type Watch = <Backend as native::Dir>::Watch;

#[derive(Debug)]
pub struct Release<T>(marker::PhantomData<T>);

impl<T> Default for Release<T> {
    fn default() -> Self {
        Self(marker::PhantomData)
    }
}

impl<T> Return for Release<T> {
    type Item = T;

    fn return_item(self, item: Self::Item) {
        drop(item);
    }
}

type Parts<F, R, O> = (F, Lease<R, Open>, O);

/// A read whose nonempty buffer capacity was admitted exactly once.
pub struct ReadRequest<R: Return, F = File, O = Offset> {
    file: F,
    output: buffer::raw::Output<R>,
    offset: O,
}

impl<R: Return<Item: buffer::raw::Target>> ReadRequest<R> {
    /// Reuses the admitted allocation without filling or copying it.
    pub fn at(mut self, offset: Offset) -> Self {
        self.offset = offset;
        self
    }

    pub const fn offset(&self) -> Offset {
        self.offset
    }

    /// Selects the left allocation without copying its initialized prefix.
    pub fn try_append(
        mut self,
        offset: Offset,
    ) -> Result<Self, Rejected<Self, buffer::raw::SizeError>> {
        if self.output.try_append().is_err() {
            return Err(Rejected::new(self, buffer::raw::SizeError::Empty));
        }
        Ok(self.at(offset))
    }
}

impl<'d> ReadRequest<Release<storage::Owned<Budget<'d>>>> {
    pub fn try_allocate(
        file: File,
        budget: &Budget<'d>,
        length: transfer::NonZero,
        offset: Offset,
    ) -> Result<Self, storage::AllocError<credit::Error>> {
        Ok(Self {
            file,
            output: buffer::raw::Output::try_allocate(Release::default(), *budget, length.bound())?,
            offset,
        })
    }
}

impl<R: Return<Item: buffer::raw::Target>, F, O> ReadRequest<R, F, O> {
    pub fn try_new(
        file: F,
        output: Lease<R, Open>,
        offset: O,
    ) -> Result<Self, Rejected<Parts<F, R, O>, buffer::raw::SizeError>> {
        match buffer::raw::Output::try_new(output) {
            Ok(output) => Ok(Self {
                file,
                output,
                offset,
            }),
            Err(rejected) => {
                let (output, cause) = rejected.into_parts();
                Err(Rejected::new((file, output, offset), cause))
            }
        }
    }

    pub fn into_parts(self) -> Parts<F, R, O> {
        (self.file, self.output.into_lease(), self.offset)
    }

    pub fn output(&self) -> Value<&[u8]> {
        self.output.initialized()
    }
}

#[repr(transparent)]
pub struct Read<R: Return, F = File, O = Offset>(ReadRequest<R, F, O>);

impl<R: Return<Item: buffer::raw::Target>> From<ReadRequest<R>> for Read<R> {
    fn from(mut request: ReadRequest<R>) -> Self {
        request.output.truncate();
        Self(request)
    }
}

impl<R: Return<Item: buffer::raw::Target>> From<ReadRequest<R, Watch, ()>> for Read<R, Watch, ()> {
    fn from(mut request: ReadRequest<R, Watch, ()>) -> Self {
        request.output.reset();
        Self(request)
    }
}

impl<R: Return, F, O> Read<R, F, O> {
    pub fn into_request(self) -> ReadRequest<R, F, O> {
        self.0
    }
}

/// Absolute byte position representable by every file backend.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Offset(file::Offset);

/// Exact position or length outside the absolute file-offset domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Overflow {
    pub actual: u64,
    pub maximum: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Extent {
    offset: Offset,
    length: transfer::Len,
}

impl From<Len> for Offset {
    fn from(length: Len) -> Self {
        Self(length.0)
    }
}

impl From<transfer::Len> for Offset {
    fn from(length: transfer::Len) -> Self {
        Self(file::Offset::clamp(length.into_raw() as u64))
    }
}

impl Offset {
    pub const fn fixed<const OFFSET: u64>() -> Self {
        const { assert!(OFFSET <= i64::MAX as u64) };
        Self(file::Offset::clamp(OFFSET))
    }

    pub const fn try_new(value: u64) -> Result<Self, Overflow> {
        match file::Offset::new(value) {
            Some(value) => Ok(Self(value)),
            None => Err(Overflow {
                actual: value,
                maximum: i64::MAX as u64,
            }),
        }
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    pub const fn checked_add(self, length: transfer::Len) -> Result<Self, Extent> {
        let value = self.get() + length.into_raw() as u64;
        match Self::try_new(value) {
            Ok(value) => Ok(value),
            Err(_) => Err(Extent::new(self, length)),
        }
    }
}

impl Extent {
    const fn new(offset: Offset, length: transfer::Len) -> Self {
        Self { offset, length }
    }
}

const _: () = {
    assert!(mem::size_of::<Offset>() == mem::size_of::<u64>());
    assert!(mem::align_of::<Offset>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Extent>() == 2 * mem::size_of::<u64>());
    assert!(mem::align_of::<Extent>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Result<Offset, Extent>>() == 3 * mem::size_of::<u64>());
    assert!(mem::align_of::<Result<Offset, Extent>>() == mem::align_of::<u64>());
};

/// One owned file descriptor, including its kernel file offset and locks.
#[repr(transparent)]
pub struct File {
    fd: fd::OwnedFd,
    thread: ThreadBound,
}

impl File {
    pub fn try_read<'a>(&self, bytes: &'a mut [u8]) -> Result<&'a mut [u8], Errno> {
        Backend::read::<dope_sys::Errno>(fd::AsFd::as_fd(self), bytes)
    }

    pub fn try_write<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], Errno> {
        Backend::write::<dope_sys::Errno>(fd::AsFd::as_fd(self), bytes)
    }

    pub fn metadata(&self) -> Result<Metadata, Errno> {
        Backend::metadata(fd::AsFd::as_fd(self)).map(Metadata::new)
    }

    /// Attempts an exclusive advisory lock without waiting for its current owner.
    pub fn try_lock(&self) -> Result<(), Errno> {
        Backend::try_lock::<dope_sys::Errno>(fd::AsFd::as_fd(self))
    }

    pub fn try_sync(&self) -> Result<(), Errno> {
        Backend::sync::<dope_sys::Errno>(fd::AsFd::as_fd(self))
    }
}

impl fd::AsFd for File {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl From<fd::OwnedFd> for File {
    fn from(file: fd::OwnedFd) -> Self {
        Self {
            fd: file,
            thread: ThreadBound::NEW,
        }
    }
}

impl From<fs::File> for File {
    fn from(file: fs::File) -> Self {
        Self {
            fd: file.into(),
            thread: ThreadBound::NEW,
        }
    }
}

impl From<File> for fs::File {
    fn from(file: File) -> Self {
        file.fd.into()
    }
}

impl From<File> for fd::OwnedFd {
    fn from(file: File) -> Self {
        file.fd
    }
}

const _: () = {
    assert!(size_of::<File>() == size_of::<fd::OwnedFd>());
    assert!(align_of::<File>() == align_of::<fd::OwnedFd>());
};
