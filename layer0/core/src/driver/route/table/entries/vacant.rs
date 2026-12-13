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
    pub fn insert(self, value: T) -> &'a mut T {
        self.inner.stage(value).commit().into_mut()
    }

    pub fn epoch(&self) -> route::Epoch {
        self.inner.key().generation()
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
