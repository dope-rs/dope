use std::{
    num,
    os::fd::{BorrowedFd, OwnedFd},
};

use crate::{
    Errno,
    io::socket::{Setup, addr, msg},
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

/// Native readiness and stream operations on ordinary descriptors.
pub trait Batch {
    type Request<'a>;
    type Select<Enabled, Disabled>;
    type Permit: Copy;

    fn is_resource(error: Errno) -> bool {
        matches!(
            error.code().get(),
            libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM
        )
    }

    fn batch() -> Option<Self::Permit>;
    fn accept(
        permit: Self::Permit,
        listener: BorrowedFd<'_>,
        peer: addr::Output<'_>,
    ) -> Result<OwnedFd, Errno>;
    fn poll(permit: Self::Permit, listener: BorrowedFd<'_>) -> Self::Request<'_>;
    fn recv(permit: Self::Permit, stream: BorrowedFd<'_>) -> Self::Request<'_>;
    fn send_msg<'a>(
        permit: Self::Permit,
        stream: BorrowedFd<'a>,
        message: msg::Message<'a>,
    ) -> Self::Request<'a>;
    fn shutdown(permit: Self::Permit, stream: BorrowedFd<'_>) -> Self::Request<'_>;
}

#[derive(Debug)]
pub enum Error {
    Syscall(Errno),
    Registration(registry::Failure),
    Setup(Setup),
    Capacity { close: Result<(), Errno> },
}
