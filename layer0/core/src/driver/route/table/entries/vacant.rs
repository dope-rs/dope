use o3::depot::arena::slab::{entries, external};
use std::mem::MaybeUninit;

use crate::driver::{route, route::table, route::table::entries::occupied};

#[repr(transparent)]
pub struct Entry<'a, T, Tag: route::Tag> {
    pub(in crate::driver::route::table) inner:
        external::Vacant<'a, T, route::Epoch, Tag, entries::Exclusive<true>, { table::PARTITIONS }>,
}

impl<'a, T, Tag: route::Tag> Entry<'a, T, Tag> {
    pub fn uninit(&mut self) -> &mut MaybeUninit<T> {
        self.inner.uninit()
    }

    pub fn insert(self, value: T) {
        self.inner.commit(value);
    }

    pub fn stage(self, value: T) -> Staged<'a, T, Tag> {
        Staged {
            inner: self.inner.stage(value),
        }
    }

    pub fn key(&self) -> table::Key<Tag> {
        table::Key::new(self.inner.key())
    }
}

#[repr(transparent)]
pub struct Staged<'a, T, Tag: route::Tag> {
    inner: external::Occupied<
        'a,
        T,
        route::Epoch,
        Tag,
        entries::Exclusive<true>,
        { table::PARTITIONS },
        true,
    >,
}

impl<'a, T, Tag: route::Tag> Staged<'a, T, Tag> {
    pub fn get_mut(&mut self) -> &mut T {
        self.inner.get_mut()
    }

    pub fn publish(self) -> occupied::Entry<'a, T, Tag> {
        occupied::Entry(self.inner.commit())
    }

    pub fn reject(self) -> T {
        self.inner.reject()
    }
}
