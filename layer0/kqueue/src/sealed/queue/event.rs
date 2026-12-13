use crate::reactor::ready::delivery;
use dope_sys::{Errno, kernel};

/// One initialized record returned by kevent.
#[repr(transparent)]
pub struct Event(libc::kevent);

impl Event {
    pub(crate) fn ident(&self) -> libc::uintptr_t {
        self.0.ident
    }
}

impl delivery::Event for &Event {
    fn filter(&self) -> i16 {
        self.0.filter
    }

    fn error(&self) -> Option<Errno> {
        if self.0.flags & libc::EV_ERROR == 0 {
            return None;
        }
        // SAFETY: only the kernel initializes these records. EV_ERROR carries zero or errno.
        unsafe { kernel::raw::Status::new(self.0.data as libc::c_int) }
            .try_direct()
            .err()
    }

    fn is_eof(&self) -> bool {
        self.0.flags & libc::EV_EOF != 0
    }

    fn data(self) -> usize {
        self.0.udata.addr()
    }
}
