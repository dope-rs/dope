use std::{
    num,
    os::fd::{BorrowedFd, OwnedFd},
};

use crate::{
    Errno,
    engine::admit,
    io::{
        request,
        socket::{Setup, addr},
    },
    table::registry,
};

/// Native accept failures retain the host's readiness-only terminal cases.
pub trait Source {
    type Failure<F: From<Errno>>: From<Errno> + Into<F>;

    /// Maximum simultaneous native accept operations on one listener.
    const MAX_IN_FLIGHT: num::NonZero<usize>;

    /// Whether one native accept failure permits another attempt on the listener.
    /// Resource exhaustion never permits an unconditional retry; retain its exact error.
    fn is_retryable(error: Errno) -> bool;

    /// Whether actual descriptor retirement permits one later attempt after this error.
    /// This does not establish a pending retirement or identify the error's origin.
    fn can_defer(error: Errno) -> bool;
}

/// Builds an accept request that returns an owned descriptor, where supported.
pub trait Owned<C: request::Context>: admit::Native + request::Source<C> {
    fn accept_fd<const MULTI: bool>(listener: &Self::Target) -> Option<Self::Request<'_>>;
}

/// Native readiness and stream operations on ordinary descriptors.
pub trait Batch: admit::Native {
    type Select<Enabled, Disabled>;
    type Permit: Copy;

    fn is_resource(error: Errno) -> bool {
        matches!(
            error.code().get(),
            libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM
        )
    }

    fn batch() -> Option<<Self as Batch>::Permit>;
    fn accept(
        permit: <Self as Batch>::Permit,
        listener: BorrowedFd<'_>,
        peer: addr::Output<'_>,
    ) -> Result<OwnedFd, Errno>;
    fn poll(permit: <Self as Batch>::Permit, listener: BorrowedFd<'_>) -> Self::Request<'_>;
    fn recv(permit: <Self as Batch>::Permit, stream: BorrowedFd<'_>) -> Self::Request<'_>;
    fn send_msg<'a>(
        permit: <Self as Batch>::Permit,
        stream: BorrowedFd<'a>,
        message: impl crate::io::raw::Message<'a>,
    ) -> Self::Request<'a>;
    fn shutdown(permit: <Self as Batch>::Permit, stream: BorrowedFd<'_>) -> Self::Request<'_>;
}

#[derive(Debug)]
pub enum Error {
    Syscall(Errno),
    Registration(registry::Failure),
    Setup(Setup),
    Capacity { close: Result<(), Errno> },
}
