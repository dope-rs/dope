use std::{
    mem,
    os::fd::{self, OwnedFd},
    ptr,
};

use crate::table::change;
use dope_sys::{Errno, io::reactor, kernel};
use fd::{AsFd as _, AsRawFd as _, FromRawFd as _};
use o3::base::marker::ThreadBound;

use crate::Backend;

mod event;
pub(crate) use event::Event;

#[derive(Debug)]
#[repr(transparent)]
pub(crate) struct Queue(fd::OwnedFd, ThreadBound);

impl Queue {
    pub(crate) fn new() -> Result<Self, reactor::Create> {
        use dope_sys::io::{fd::Fd as _, reactor::Create};

        // SAFETY: kqueue takes no pointers and returns a fresh descriptor or -1.
        let file = unsafe {
            let value = kernel::raw::Status::new(libc::kqueue())
                .try_value::<Backend, Errno>()
                .map_err(Create::Open)?;
            OwnedFd::from_raw_fd(value.get())
        };
        let queue = Self(file, ThreadBound::NEW);
        Backend::set_retry::<{ libc::F_SETFD }, Errno>(queue.0.as_fd(), libc::FD_CLOEXEC)
            .map_err(Create::Cloexec)?;
        Ok(queue)
    }

    /// Zero output capacity proves that a successful submission returns no events.
    pub(crate) fn submit<C: change::Batch<Event = libc::kevent>>(
        &self,
        changes: &C,
    ) -> Result<(), Errno> {
        Self::wait(self.as_fd(), changes, &mut [], 0, None)?;
        Ok(())
    }

    pub(crate) fn wait<'a, C: change::Batch<Event = libc::kevent>, const N: usize>(
        file: fd::BorrowedFd<'_>,
        changes: &C,
        events: &'a mut [mem::MaybeUninit<Event>; N],
        limit: usize,
        timeout: Option<&libc::timespec>,
    ) -> Result<&'a [Event], Errno> {
        const {
            assert!(C::MAX <= libc::c_int::MAX as usize);
            assert!(N <= libc::c_int::MAX as usize);
        }
        let changes = changes.as_slice();
        let slots = limit.min(N) as libc::c_int;
        unsafe {
            let raw = libc::kevent(
                file.as_raw_fd(),
                changes.as_ptr(),
                changes.len() as libc::c_int,
                events.as_mut_ptr().cast(),
                slots,
                timeout.map_or(ptr::null(), ptr::from_ref),
            );
            let count = kernel::raw::Status::new(raw).try_count::<Backend, Errno>()?;
            Ok(events.get_unchecked(..count.get()).assume_init_ref())
        }
    }
}

impl fd::AsFd for Queue {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.0.as_fd()
    }
}

const _: () = {
    assert!(mem::size_of::<Option<Queue>>() == mem::size_of::<Option<fd::OwnedFd>>());
};
