use std::ptr;

use crate::table::change;
use dope_sys::table::change::Filter;

use crate::store::change::{Entry, Id, entry::Update};

pub struct Interest<'a, S: change::Slots, const FILTER: i16> {
    pub(super) id: Id<S::Physical>,
    pub(super) entry: Entry<'a>,
}

impl<S: change::Slots, const FILTER: i16> Interest<'_, S, FILTER> {
    pub fn id(&self) -> Id<S::Physical> {
        self.id
    }

    pub fn arm(self, flags: u16, data: S::Data) {
        self.upsert(flags, ptr::without_provenance_mut(data.into()));
    }

    pub fn delete(self) {
        self.upsert(libc::EV_DELETE, ptr::null_mut());
    }

    pub fn discard(self) {
        self.entry.set(None);
    }
}

impl<S: change::Slots> Interest<'_, S, { libc::EVFILT_WRITE }> {
    pub fn cancel(self) {
        if self.entry.get().is_none() {
            self.upsert(libc::EV_DELETE, ptr::null_mut());
        } else {
            self.discard();
        }
    }
}

impl<S: change::Slots, const FILTER: i16> Interest<'_, S, FILTER> {
    pub(crate) const KIND: Filter = if FILTER == libc::EVFILT_READ {
        Filter::Read
    } else {
        assert!(FILTER == libc::EVFILT_WRITE);
        Filter::Write
    };

    fn upsert(self, flags: u16, data: *mut libc::c_void) {
        if let Some(mut current) = self.entry.get()
            && current.flags & libc::EV_ADD != 0
            && flags & (libc::EV_ADD | libc::EV_DELETE) == 0
        {
            current.flags |= flags;
            current.data = data;
            self.entry.set(Some(current));
            return;
        }
        self.entry.set(Some(Update {
            fd: self.id.fd(),
            filter: Self::KIND,
            flags,
            data,
        }));
    }
}
