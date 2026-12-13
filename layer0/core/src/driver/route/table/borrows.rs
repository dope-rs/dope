use external::errors;
use o3::depot::{
    self,
    arena::slab::{self, external, sibling},
    queue::indexed::fifo,
};
use table::{
    MAX, Paired,
    entries::{occupied, vacant},
};

use crate::driver::{
    route,
    route::{indices, table, table::conn},
};

type Selected<'a, T, Tag, C> = (occupied::Entry<'a, T, Tag>, sibling::Row<'a, C>);
type Located<'a, 'd, P, T, Tag, F, C> = Selected<'a, T, Tag, Paired<'d, P, F, C>>;
type Columns<I, C> = (fifo::List<(), I>, C);
type Queued<'a, T, Tag, I, C> = Ready<'a, T, Tag, Columns<I, C>>;

#[repr(transparent)]
pub struct Access<'a, T, Tag: route::Tag, C = ()>(
    pub(in crate::driver::route::table) &'a mut sibling::Table<table::Storage<T, Tag>, C>,
);

impl<'a, 'd, P, T, Tag: route::Tag, F, C> Access<'a, T, Tag, Paired<'d, P, F, C>> {
    pub fn select(
        self,
        key: sibling::Key<'d, P, MAX>,
    ) -> Result<Located<'a, 'd, P, T, Tag, F, C>, Self> {
        let (entry, row) = self.0.select(key).map_err(Self)?;
        Ok((occupied::Entry(entry), row))
    }
}

impl<'a, T, Tag: route::Tag> Access<'a, T, Tag> {
    pub fn try_reserve(self) -> Result<vacant::Entry<'a, T, Tag>, slab::Vacancy> {
        Ok(Grant(self.0.try_grant()?).reserve())
    }
}

impl<'a, T, Tag: route::Tag, C> Access<'a, T, Tag, C> {
    pub fn get(self, parts: table::Parts<Tag>) -> Option<&'a mut T> {
        Some(self.occupied(parts)?.into_mut())
    }

    pub fn occupied(self, parts: table::Parts<Tag>) -> Option<occupied::Entry<'a, T, Tag>> {
        self.try_occupied(parts).ok()
    }

    pub fn try_occupied(
        self,
        parts: table::Parts<Tag>,
    ) -> Result<occupied::Entry<'a, T, Tag>, errors::Lookup<route::Epoch, Tag>> {
        Ok(self.try_row(parts)?.0)
    }

    pub fn try_row(
        self,
        parts: table::Parts<Tag>,
    ) -> Result<Selected<'a, T, Tag, C>, errors::Lookup<route::Epoch, Tag>> {
        let (entry, row) = self.0.try_occupied(parts.external())?;
        Ok((occupied::Entry(entry), row))
    }

    /// Borrows the current owner directly from this table's physical slot.
    pub fn at(self, index: indices::SlotIndex) -> Option<occupied::Entry<'a, T, Tag>> {
        Some(self.row_at(index).ok()?.0)
    }

    pub fn row_at(self, index: indices::SlotIndex) -> Result<Selected<'a, T, Tag, C>, Self> {
        let (entry, row) = self.0.occupied_at(index.raw()).map_err(Self)?;
        Ok((occupied::Entry(entry), row))
    }

    pub fn try_head(self, capacity: conn::Capacity) -> Result<Grant<'a, T, Tag, C>, slab::Vacancy> {
        self.0.try_grant_in(0..capacity.count().get()).map(Grant)
    }

    /// Selects physical capacity before identity, excluding one held slot.
    pub fn try_except(
        self,
        capacity: conn::Capacity,
        excluded: indices::SlotIndex,
    ) -> Result<Grant<'a, T, Tag, C>, slab::Vacancy> {
        self.0
            .try_except(0..capacity.count().get(), excluded.raw())
            .map(Grant)
    }
}

#[repr(transparent)]
pub struct Grant<'a, T, Tag: route::Tag, C = ()>(
    sibling::Grant<'a, external::Grant<'a, T, route::Epoch, Tag, { table::PARTITIONS }>, C>,
);

impl<'a, T, Tag: route::Tag> Grant<'a, T, Tag> {
    pub fn reserve(self) -> vacant::Entry<'a, T, Tag> {
        self.reserve_row().0
    }
}

impl<'a, T, Tag: route::Tag, C> Grant<'a, T, Tag, C> {
    pub fn reserve_row(self) -> (vacant::Entry<'a, T, Tag>, sibling::Row<'a, C>) {
        let (inner, row) = self.0.reserve();
        (vacant::Entry { inner }, row)
    }
}

#[repr(transparent)]
pub struct Ready<'a, T, Tag: route::Tag, C>(sibling::Ready<'a, table::Storage<T, Tag>, C>);

impl<'a, T, Tag: route::Tag, I: depot::raw::Compact, C> Access<'a, T, Tag, Columns<I, C>> {
    pub fn pop(self) -> Option<Queued<'a, T, Tag, I, C>> {
        self.0.pop().map(Ready)
    }
}

impl<'a, T, Tag: route::Tag, I: depot::raw::Compact, C> Ready<'a, T, Tag, Columns<I, C>> {
    pub fn get_mut(&mut self) -> &mut T {
        self.0.get_mut()
    }

    pub fn finish(self, retry: bool) -> Access<'a, T, Tag, Columns<I, C>> {
        Access(self.0.finish(retry))
    }

    pub fn into_row(self) -> Selected<'a, T, Tag, Columns<I, C>> {
        let (entry, row) = self.0.into_row();
        (occupied::Entry(entry), row)
    }
}
