use std::{
    iter, mem,
    num::NonZero,
    os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd},
    slice,
};

use dope_sys::{
    Errno,
    io::file::{self, native, watch},
    kernel,
};

use crate::{Backend, Cursor, Events, Frames, State, Stream, Watch, WatchPath, sealed};

impl native::Dir for Backend {
    type Cursor<'a> = Cursor<'a>;
    type Stream = Stream;
    type Watch = Watch;
    type Events<'a> = Events<'a>;
    const WATCH_CHANGES: bool = true;

    fn watch_dir(dir: BorrowedFd<'_>) -> Result<Option<Self::Watch>, Errno> {
        sealed::register(WatchPath::Dir(dir)).map(Some)
    }

    fn read_changes<'a>(
        watch: &Self::Watch,
        output: &'a mut [mem::MaybeUninit<u8>; 4096],
    ) -> Result<impl Iterator<Item = Option<&'a [u8]>>, Errno> {
        // SAFETY: read may initialize only this exclusive, fixed-size destination.
        let mut events = unsafe {
            let raw = libc::read(
                watch.file.as_raw_fd(),
                output.as_mut_ptr().cast(),
                output.len(),
            );
            let count = kernel::raw::Status::from_count(raw).try_count::<Backend, Errno>()?;
            Frames::new(slice::from_raw_parts(
                output.as_ptr().cast(),
                count.into_usize(),
            ))
        };
        Ok(iter::from_fn(move || {
            let (mask, name) = events.next()?;
            Some(
                (mask.get() & (sealed::CHANGES | libc::IN_MOVED_TO) != 0 && !name.is_empty())
                    .then_some(name),
            )
        }))
    }

    fn watch_events<'a>(_: &Self::Watch, records: watch::Records<'a>) -> Self::Events<'a> {
        Events(records.0)
    }

    fn from_fd<E: From<Errno>>(file: OwnedFd) -> Result<Self::Stream, file::OpenError<E>> {
        Ok(Stream {
            file,
            state: State::try_new().map_err(file::OpenError::Allocation)?,
        })
    }

    fn entries(stream: &mut Self::Stream) -> (BorrowedFd<'_>, Cursor<'_>) {
        let file = stream.file.as_fd();
        let state = &mut stream.state;
        (file, Cursor { file, state })
    }

    fn next<'a>(cursor: &'a mut Self::Cursor<'_>) -> Result<Option<file::Entry<'a>>, Errno> {
        let (kind, name) = match cursor.state.entry() {
            Ok(entry) => entry,
            Err(mut refill) => unsafe {
                let output = refill.buffer();
                let result = libc::syscall(
                    libc::SYS_getdents64,
                    cursor.file.as_raw_fd(),
                    output.as_mut_ptr(),
                    output.len(),
                );
                let status = kernel::raw::Status::from_count(result as libc::ssize_t);
                let count = match status.try_count::<Self, Errno>() {
                    Ok(count) => count,
                    Err(Errno::NOT_FOUND) => return Ok(None),
                    Err(error) => return Err(error),
                };
                let Some(count) = NonZero::new(count.into_usize()) else {
                    return Ok(None);
                };
                refill.commit(count)
            },
        };
        Ok(Some(file::Entry {
            name,
            kind: file::Kind::from_dirent(kind),
        }))
    }
}
