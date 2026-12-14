use std::{convert::Infallible, ops::Deref};

use dope_core::driver::{
    life::finish::Credit,
    route::{
        self, Identity,
        indices::SlotIndex,
        table::{self, conn},
    },
};
use o3::{
    alloc::Global,
    base::num::Epoch,
    buffer::resident,
    depot::{
        arena::slab::{self, external, sibling},
        capacity::Count,
    },
    mem::{self, slot},
};

use crate::network::{
    conn::pool::{
        Lookup, Slab,
        recv::storage::{self, Columns, Grant, Mode, Occupied, Row, Seal},
    },
    wire,
};

pub struct Table<'d, T, ID: Identity, S, P: Mode, R> {
    pub(in crate::network::conn::pool) rows: Slab<T, ID, Columns<'d, ID, S, P, R>>,
}

fn external<ID: Identity>(parts: table::Parts<ID>) -> external::Key<Epoch, ID> {
    external::Key::new(parts.slot().index().get(), parts.epoch())
}

impl<'d, T, ID: Identity, S: Store, P: Mode, R> Table<'d, T, ID, S, P, R> {
    pub(crate) fn len(&self) -> Count {
        self.rows.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == Count::EMPTY
    }

    pub(crate) fn capacity(&self) -> Count {
        self.rows.capacity()
    }

    pub(crate) fn available(&self) -> Count {
        Count::new(self.capacity().raw() - self.len().raw())
    }

    pub(crate) fn get(&self, parts: table::Parts<ID>) -> Option<&T> {
        self.rows.get(external(parts))
    }

    pub(crate) fn get_mut(&mut self, parts: table::Parts<ID>) -> Option<&mut T> {
        Some(self.rows.try_occupied(external(parts)).ok()?.0.into_mut())
    }

    pub(crate) fn at_mut(&mut self, lane: SlotIndex) -> Option<&mut T> {
        Some(self.rows.occupied_at(lane.index().get()).ok()?.0.into_mut())
    }

    pub(crate) fn try_entry<'a>(
        &'a mut self,
        target: route::Target<'d, ID>,
    ) -> Lookup<storage::Selected<'a, 'd, T, ID, S, P, R>, ID>
    where
        'd: 'a,
        R: 'a,
    {
        Ok(self.try_row(target)?.with_key(target))
    }

    pub(crate) fn try_row(
        &mut self,
        target: route::Target<'d, ID>,
    ) -> Lookup<Row<'_, 'd, T, ID, S, P, R>, ID> {
        let (entry, columns) = self.rows.try_occupied(external(target.parts()))?;
        Ok(Row::new(entry, columns))
    }

    pub(crate) fn grant(&mut self) -> Result<Grant<'_, 'd, T, ID, S, P, R>, slab::Vacancy> {
        self.rows.try_grant().map(Grant)
    }

    pub(crate) fn detach(&self, credit: Credit<'_, 'd>) {
        let (_, (_, (_, retained))) = self.rows.columns();
        if let Some(storage) = P::credits::<R>(retained) {
            credit.detach(storage);
        }
    }

    pub(crate) fn pending(&self) -> usize {
        self.rows.columns().0.len()
    }
}

type Live<'a, T> = slot::Occupied<'a, T, (), slot::Tagged>;

pub trait Store: Seal + Sized + sibling::Column {
    type Value;
    type Stash<'a>
    where
        Self: 'a;

    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource>;
    fn select<'a, T, Tag: route::Tag>(
        entry: Occupied<'a, T, Tag>,
        row: sibling::Row<'a, Self>,
    ) -> Slot<'a, T, Tag, Self>;
    fn split<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Stash<'a>);

    fn occupied<'a, 's: 'a>(_: &'a mut Self::Stash<'s>) -> Option<Live<'a, Self::Value>>
    where
        Self: 's,
    {
        None
    }

    fn is_pending<T, Tag: route::Tag>(slot: &mut Slot<'_, T, Tag, Self>) -> bool {
        Self::occupied(&mut slot.tail).is_some()
    }

    fn clear<'a>(mut stash: Self::Stash<'a>)
    where
        Self: 'a,
    {
        if let Some(live) = Self::occupied(&mut stash) {
            live.clear();
        }
    }
}

impl Store for () {
    type Value = Infallible;
    type Stash<'a> = ();

    fn try_new(_: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(())
    }

    fn select<'a, T, Tag: route::Tag>(
        entry: Occupied<'a, T, Tag>,
        _: sibling::Row<'a, Self>,
    ) -> Slot<'a, T, Tag, Self> {
        Slot { entry, tail: () }
    }

    fn split<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Stash<'a>) {
        (slot.get_mut(), ())
    }
}

type Queued<'w, 'd, W, P> = Box<[mem::raw::Storage<storage::Stash<'w, 'd, W, P>>]>;

impl<'w, W: wire::Spec + 'w, P: resident::Payer + 'w> Seal for Queued<'w, '_, W, P> {}

impl<'w, 'd, W: wire::Spec + 'w, P: resident::Payer + 'w> Store for Queued<'w, 'd, W, P> {
    type Value = storage::Stash<'w, 'd, W, P>;
    type Stash<'a>
        = &'a mut mem::raw::Storage<Self::Value>
    where
        Self: 'a;

    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Global
            .try_blank(cap.entries().get())
            .map_err(dope_net::Resource::Allocation)
    }

    fn select<'a, T, Tag: route::Tag>(
        entry: Occupied<'a, T, Tag>,
        row: sibling::Row<'a, Self>,
    ) -> Slot<'a, T, Tag, Self> {
        Slot {
            entry,
            tail: row.slot(),
        }
    }

    fn split<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Stash<'a>) {
        (slot.entry.get_mut(), slot.tail)
    }

    fn occupied<'a, 's: 'a>(stash: &'a mut Self::Stash<'s>) -> Option<Live<'a, Self::Value>>
    where
        Self: 's,
    {
        stash.occupied()
    }
}

pub struct Slot<'a, T, Tag: route::Tag, S: Store + 'a> {
    pub(super) entry: Occupied<'a, T, Tag>,
    pub(super) tail: S::Stash<'a>,
}

impl<'a, T, Tag: route::Tag, S: Store> Deref for Slot<'a, T, Tag, S> {
    type Target = Occupied<'a, T, Tag>;

    fn deref(&self) -> &Self::Target {
        &self.entry
    }
}

impl<'a, T, Tag: route::Tag, S: Store> Slot<'a, T, Tag, S> {
    pub(crate) fn into_entry(self) -> Occupied<'a, T, Tag> {
        self.entry
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.entry.get_mut()
    }
}
