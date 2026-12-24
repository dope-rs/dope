use dope_sys::{kernel, ring::soft};
use std::{
    os::fd::{self, AsFd as _, AsRawFd as _},
    time,
};

/// one kqueue change, or one event
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Event(libc::kevent);

impl Event {
    pub(crate) const BLANK: Self = Self::once(0, 0, 0);

    const fn once(ident: usize, filter: i16, word: u32) -> Self {
        use libc::{EV_ADD, EV_ONESHOT};
        use std::ptr::without_provenance_mut;
        Self(libc::kevent {
            ident,
            filter,
            flags: EV_ADD | EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: without_provenance_mut(word as usize),
        })
    }

    /// fires once, when the file is ready this way
    pub(crate) fn new(file: fd::BorrowedFd<'_>, way: soft::Way, word: u32) -> Self {
        use libc::EVFILT_READ;
        let filter = match way {
            soft::Way::In => EVFILT_READ,
            soft::Way::Out => libc::EVFILT_WRITE,
        };
        Self::once(file.as_raw_fd() as usize, filter, word)
    }
}

impl From<&Event> for (u32, soft::Way) {
    fn from(event: &Event) -> Self {
        let way = if event.0.filter == libc::EVFILT_WRITE {
            soft::Way::Out
        } else {
            soft::Way::In
        };
        (event.0.udata.addr() as u32, way)
    }
}

#[derive(Debug)]
pub(crate) struct Queue(fd::OwnedFd);

impl Queue {
    pub(crate) fn open() -> Result<Self, kernel::Error> {
        use dope_sys::Cloexec;
        // SAFETY: a fresh descriptor
        let queue = unsafe {
            use libc::kqueue;
            kernel::raw::Native::owned(kqueue())?
        };
        Cloexec::set(queue.as_fd())?;
        Ok(Self(queue))
    }

    /// registers the changes, then waits; a signal ends the wait with no event
    pub(crate) fn turn<'a>(
        &self,
        asked: &[Event],
        found: &'a mut [Event; soft::MOST],
        limit: Option<time::Duration>,
    ) -> Result<&'a [Event], kernel::Error> {
        use std::ptr::{from_ref, null};
        /// the longest wait that the kernel accepts
        const LONGEST: time::Duration = time::Duration::from_secs(100_000_000);
        let limit = limit.map(|span| {
            use libc::timespec;
            let span = span.min(LONGEST);
            timespec {
                tv_sec: span.as_secs() as _,
                tv_nsec: span.subsec_nanos() as _,
            }
        });
        let limit = limit.as_ref().map_or(null(), from_ref);
        // SAFETY: two lists with their lengths and a time, all live through the call
        let count = unsafe {
            use libc::c_int;
            let (wishes, room) = (asked.len() as c_int, found.len() as c_int);
            let (from, to) = (asked.as_ptr().cast(), found.as_mut_ptr().cast());
            libc::kevent(self.0.as_raw_fd(), from, wishes, to, room, limit)
        };
        let count = match usize::try_from(count) {
            Ok(count) => count,
            Err(_minus) => match kernel::raw::Native::last() {
                kernel::Error::EINTR => 0,
                cause => return Err(cause),
            },
        };
        match found.get(..count) {
            Some(found) => Ok(found),
            None => kernel::raw::Native::invalid(format_args!("kevent count {count}")),
        }
    }
}
