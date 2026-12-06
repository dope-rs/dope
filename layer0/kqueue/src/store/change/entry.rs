use std::{cell::Cell, os::fd, ptr};

use dope_sys::table::change::Filter;
use o3::depot::index::set;

#[derive(Clone, Copy)]
pub(super) struct Update {
    pub(super) fd: fd::RawFd,
    pub(super) filter: Filter,
    pub(super) flags: u16,
    pub(super) data: *mut libc::c_void,
}

impl Update {
    pub(super) fn delete(fd: fd::RawFd, filter: Filter) -> Self {
        Self {
            fd,
            filter,
            flags: libc::EV_DELETE,
            data: ptr::null_mut(),
        }
    }

    pub(super) fn native(self) -> libc::kevent {
        libc::kevent {
            ident: self.fd as libc::uintptr_t,
            filter: match self.filter {
                Filter::Read => libc::EVFILT_READ,
                Filter::Write => libc::EVFILT_WRITE,
            },
            flags: self.flags,
            fflags: 0,
            data: 0,
            udata: self.data,
        }
    }
}

#[derive(Default)]
pub(super) struct Record {
    pub(super) value: Cell<Option<Update>>,
    pub(super) planned: Cell<fd::RawFd>,
}

pub(super) struct Entry<'a> {
    pub(super) record: &'a Record,
    pub(super) pending: set::Entry<&'a set::State<(), usize, 2>, (), usize, 2>,
    pub(super) count: &'a Cell<usize>,
}

impl Entry<'_> {
    pub(super) fn get(&self) -> Option<Update> {
        self.record.value.get()
    }

    pub(super) fn set(&self, event: Option<Update>) {
        match (self.record.value.replace(event).is_some(), event.is_some()) {
            (false, true) => {
                self.pending.set(set::Id::at::<0>());
                self.count.set(self.count.get() + 1);
            }
            (true, false) => {
                self.pending.clear(set::Id::at::<0>());
                self.count.set(self.count.get() - 1);
            }
            _ => {}
        }
    }
}
