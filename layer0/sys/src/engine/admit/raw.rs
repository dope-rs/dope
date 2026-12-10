use std::{mem::MaybeUninit, os::fd::BorrowedFd};

use o3::{
    buffer::bytes::{self, bounded::Value},
    depot::capacity::Limit,
};

use crate::{
    Errno,
    engine::admit::{Context, Native},
    io::{
        self, file,
        reactor::Full,
        request,
        socket::{accept, addr, option},
    },
};

type Slot<C> = <<C as Context>::Native as request::Source<<C as Context>::Inputs>>::Target;
type Target<C> = <<C as Context>::Inputs as request::Context>::Target;
type Request<'a, C> = <<C as Context>::Native as Native>::Request<'a>;
type Options<C> = <<C as Context>::Native as file::File>::Options;
type Metadata<C> = <<C as Context>::Native as file::File>::Metadata;
type Watch<C> = <<C as Context>::Native as file::raw::Directory>::Watch;

/// The host's existing vacancy, reservation and committed flight.
pub trait Flight<I> {
    type Front: Into<Self::Reserved>;
    type Reserved: Into<Self::Output>;
    type Output;
    type Error: From<Full> + From<Errno>;

    /// # Safety
    /// Keep this group's free list exclusive until the returned front is consumed.
    unsafe fn front(input: I) -> Result<Self::Front, Self::Error>;
}

/// Submits into an admitted native slot. All borrowed inputs and exclusive outputs
/// remain owned by the host through terminal completion or quiescence.
pub trait Retain<C: Context>: Sized {
    /// # Safety
    /// Retain the descriptor and bytes through terminal completion or quiescence.
    unsafe fn send(
        self,
        slot: Slot<C>,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        key: C::Key,
    );

    /// # Safety
    /// Retain the descriptor and bytes through terminal completion or quiescence.
    unsafe fn send_fd(
        self,
        permit: <C::Native as accept::Batch>::Permit,
        fd: BorrowedFd<'_>,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        key: C::Key,
    ) where
        C::Native: accept::Batch;

    /// # Safety
    /// Retain the descriptor and the complete message graph through completion or quiescence.
    unsafe fn send_msg<'a>(self, slot: Slot<C>, message: impl io::raw::Message<'a>, key: C::Key);

    /// # Safety
    /// Retain the listener and exclusive peer output through completion or quiescence.
    unsafe fn accept(self, listener: Slot<C>, peer: &mut addr::Storage, key: C::Key);

    /// # Safety
    /// Retain the descriptor and address through completion or quiescence.
    unsafe fn connect(self, slot: Slot<C>, address: addr::Addr<'_>, key: C::Key);

    /// # Safety
    /// Retain all request borrows through terminal completion or quiescence.
    unsafe fn submit(self, request: Request<'_, C>, key: C::Key);

    /// # Safety
    /// Retain the directory, path and options for this flight.
    unsafe fn open(
        self,
        dir: BorrowedFd<'_>,
        path: &std::ffi::CStr,
        options: &Options<C>,
        key: C::Key,
    );

    /// # Safety
    /// Retain the descriptor and exclusive output for this flight.
    unsafe fn read_at(
        self,
        fd: BorrowedFd<'_>,
        output: Value<&mut [MaybeUninit<u8>]>,
        offset: file::Offset,
        key: C::Key,
    );

    /// # Safety
    /// Retain the descriptor and immutable input for this flight.
    unsafe fn write_at(
        self,
        fd: BorrowedFd<'_>,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        offset: file::Offset,
        key: C::Key,
    );

    /// # Safety
    /// Retain the descriptor and exclusive output for this flight.
    unsafe fn metadata(self, fd: BorrowedFd<'_>, output: &mut Metadata<C>, key: C::Key);

    /// # Safety
    /// Retain the descriptor for this flight.
    unsafe fn sync(self, fd: BorrowedFd<'_>, mode: file::Sync, key: C::Key);

    /// # Safety
    /// Retain the directory and both names for this flight.
    unsafe fn rename(
        self,
        dir: BorrowedFd<'_>,
        old: &std::ffi::CStr,
        new: &std::ffi::CStr,
        key: C::Key,
    );

    /// # Safety
    /// Retain the directory and name for this flight.
    unsafe fn unlink(self, dir: BorrowedFd<'_>, name: &std::ffi::CStr, key: C::Key);

    /// # Safety
    /// Retain the watch and exclusive output for this flight.
    unsafe fn watch(self, watch: &Watch<C>, output: Value<&mut [MaybeUninit<u8>]>, key: C::Key);
}

/// Native socket effects consume the host's admitted flight directly.
pub trait Socket<C: Context + Flight<I>, I, const N: usize> {
    /// # Safety
    /// Retain the descriptor, address and flight through completion or quiescence.
    /// Native admission must not access the host's free list.
    unsafe fn connect<O: option::Cursor>(
        &mut self,
        input: I,
        slot: Target<C>,
        options: Option<(Limit<N>, O)>,
        address: addr::Addr<'_>,
        retry: &mut bool,
    ) -> Result<C::Output, C::Error>;

    /// # Safety
    /// The descriptor and flight belong to this backend and retain its pinned values.
    /// Native admission must not access the host's free list.
    unsafe fn tune<O, D, R, E>(
        &mut self,
        input: I,
        fd: D,
        slot: Target<C>,
        options: Option<(Limit<N>, O)>,
        retry: &mut bool,
    ) -> Result<R, E>
    where
        O: option::Cursor,
        R: From<D> + From<(D, C::Output, <C::Native as Native>::Permit)>,
        E: From<(D, C::Error)>;

    /// # Safety
    /// The descriptor and flight belong to this backend and retain its pinned output.
    /// Native admission must not access the host's free list.
    unsafe fn peer<D, R, E>(
        &mut self,
        input: I,
        fd: D,
        slot: Target<C>,
        retry: &mut bool,
    ) -> Result<R, E>
    where
        R: From<(D, u32)> + From<(D, C::Output, <C::Native as Native>::Permit)>,
        E: From<(D, C::Error)>;
}
