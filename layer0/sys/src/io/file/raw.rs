use std::os::fd;

use crate::{
    Errno,
    io::file::{self, watch},
    kernel,
};

/// # Safety
/// Descriptors stay fixed until owner drop; names retain exclusive storage through borrowing.
/// Watches retain registration; events borrow only admitted records.
pub unsafe trait Directory: kernel::raw::Source {
    type Stream;
    type Watch;
    type Events<'a>: Iterator<Item = watch::Event<'a>>;

    /// # Safety
    /// Bytes contain complete initialized native records for this watch,
    /// including nonzero event masks.
    unsafe fn watch_events<'a>(watch: &Self::Watch, bytes: &'a [u8]) -> Self::Events<'a>;

    fn open_dir<E: From<Errno>>(path: &std::ffi::CStr) -> Result<Self::Stream, file::OpenError<E>>
    where
        Self: file::File,
    {
        let file = Self::open(
            path,
            file::Open::DIRECTORY | file::Open::CLOSE_ON_EXEC,
            file::Mode::new(0),
        )
        .map_err(file::OpenError::Syscall)?;
        Self::from_fd(file)
    }

    fn from_fd<E: From<Errno>>(file: fd::OwnedFd) -> Result<Self::Stream, file::OpenError<E>>;
    fn descriptor(stream: &Self::Stream) -> kernel::raw::Descriptor;
    fn next(stream: &mut Self::Stream) -> Result<Option<file::Entry<'_>>, Errno>;
}

/// # Safety
/// Each decoded success retains the uniquely transferred descriptor until
/// delivery or reclamation.
pub unsafe trait Completion {
    type Outcome;
    type Invalid;

    /// # Safety
    /// A successful outcome transfers one live descriptor from a completed
    /// open operation. Its descriptor has not been decoded or reclaimed before.
    unsafe fn open(outcome: Self::Outcome) -> Result<Result<fd::OwnedFd, Errno>, Self::Invalid>;
}
