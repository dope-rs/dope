use o3::{
    base::cell::region,
    depot::arena::slab::{entries, external},
    mem::slot,
};

use crate::driver::{route, route::table, route::table::entries::occupied};

type Placed<'p, T> =
    slot::Occupied<'p, T, region::Identity<'p>, slot::Bare, slot::raw::Guard<'p, T>>;

#[repr(transparent)]
pub struct Entry<'a, T, Tag: route::Tag> {
    pub(in crate::driver::route::table) inner:
        external::Vacant<'a, T, route::Epoch, Tag, entries::Exclusive<true>, { table::PARTITIONS }>,
}

impl<'a, T, Tag: route::Tag> Entry<'a, T, Tag> {
    pub fn insert(self, value: T) {
        self.inner.stage(value).publish();
    }

    pub fn stage(self, value: T) -> Staged<'a, T, Tag> {
        Staged {
            inner: self.inner.stage(value),
        }
    }

    pub fn key(&self) -> table::Key<Tag> {
        table::Key::new(self.inner.key())
    }

    pub fn try_place<R, E>(
        self,
        init: impl for<'p> FnOnce(
            slot::Vacant<'p, T, region::Identity<'p>>,
            region::Seed<'p, ((), ())>,
        ) -> Result<(Placed<'p, T>, R), E>,
    ) -> Result<(occupied::Entry<'a, T, Tag>, R), E> {
        let (entry, result) = self.inner.try_place(init)?;
        Ok((occupied::Entry(entry), result))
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
        self.publish().remove()
    }
}
