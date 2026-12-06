mod sealed;

pub(crate) use sealed::Registry;

use dope_sys::{
    io::reactor::read,
    table::registry::{self, Entry as _},
};
use o3::depot::map;
use std::os::fd;

use crate::reactor::input::Slot;

type Vacant<'a, V> = map::Vacancy<&'a mut map::raw::Flat<V>, u64>;

pub struct Vacancy<'a, C: read::Context> {
    value: Slot<C>,
    index: (fd::RawFd, u64),
    slot: Vacant<'a, Slot<C>>,
    fd: Vacant<'a, (fd::RawFd, u64)>,
}

impl<C: read::Context> registry::Vacancy for Vacancy<'_, C> {
    type Echo = C::Key;

    fn insert(self) -> C::Key {
        let echo = self.value.echo();
        self.slot.insert(self.value);
        self.fd.insert(self.index);
        echo
    }
}
