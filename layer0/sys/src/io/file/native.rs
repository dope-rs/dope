use std::{
    iter,
    mem::MaybeUninit,
    os::fd::{BorrowedFd, OwnedFd},
};

use crate::{Errno, io::file, kernel::errno};
use file::watch;

pub trait Dir: errno::Source {
    type Stream;
    type Cursor<'a>;
    type Watch;
    type Events<'a>: Iterator<Item = watch::Event<'a>>;
    const WATCH_CHANGES: bool = false;

    fn watch_dir(_dir: BorrowedFd<'_>) -> Result<Option<Self::Watch>, Errno> {
        Ok(None)
    }

    /// Each record names a changed entry or invalidates the whole watch.
    fn read_changes<'a>(
        _watch: &Self::Watch,
        _output: &'a mut [MaybeUninit<u8>; 4096],
    ) -> Result<impl Iterator<Item = Option<&'a [u8]>>, Errno> {
        Ok(iter::empty())
    }

    fn watch_events<'a>(watch: &Self::Watch, records: watch::Records<'a>) -> Self::Events<'a>;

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

    fn from_fd<E: From<Errno>>(file: OwnedFd) -> Result<Self::Stream, file::OpenError<E>>;
    fn entries(stream: &mut Self::Stream) -> (BorrowedFd<'_>, Self::Cursor<'_>);
    fn next<'a>(cursor: &'a mut Self::Cursor<'_>) -> Result<Option<file::Entry<'a>>, Errno>;
}
