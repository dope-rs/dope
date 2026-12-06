use std::os::fd;

use dope_sys::{
    io::reactor::read,
    table::{change::Id as _, registry, registry::Entry as _},
};
use o3::depot::{self, map, queue::indexed::fifo};

use crate::{
    reactor::input::{Key, Slot},
    store::{hash, registry::Registry},
};

pub struct Occupied<'a, C: read::Context> {
    pub(super) slot: map::Found<&'a mut map::raw::Flat<Slot<C>>>,
    pub(super) by_fd: &'a mut map::raw::Flat<(fd::RawFd, u64)>,
    pub(super) resume: &'a mut fifo::List<Key>,
}

impl<C: read::Context> registry::Occupied for Occupied<'_, C> {
    type Entry = Slot<C>;

    fn get(&self) -> &Slot<C> {
        self.slot.get()
    }

    fn remove(self) -> Slot<C> {
        let raw = self.slot.get().file().fd();
        // SAFETY: every occupied primary row has exactly one paired fd row, and
        // this exclusive borrow prevents removal or replacement of either.
        let source = unsafe {
            depot::raw::Proof::new((
                self.by_fd,
                self.slot,
                hash(raw as usize),
                |entry: &(fd::RawFd, u64)| entry.0 == raw,
            ))
        };
        let (fd, slot) = source.member();
        Registry::<C>::remove(slot, fd, self.resume)
    }
}
