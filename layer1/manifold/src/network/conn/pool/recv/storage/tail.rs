use std::{
    convert::Infallible,
    iter,
    ops::{Deref, DerefMut},
};

use dope_core::driver::{
    life::finish::Credit,
    route::{
        self, Identity,
        table::{self, Slab, conn, entries::occupied},
    },
};
use o3::{
    alloc::Global,
    buffer::resident,
    depot::arena::slab::{self, sibling},
    mem::{self, slot},
};

use crate::network::{
    conn::pool::{
        Lookup, Parsed, pending,
        recv::storage::{self, Columns, Grant, Mode, Row, Seal},
    },
    wire,
};

pub struct Table<'d, T, ID: Identity, S, P: Mode, R> {
    pub(crate) slab: Slab<T, ID, Columns<'d, ID, S, P, R>>,
}

impl<T, ID: Identity, S, P: Mode, R> DerefMut for Table<'_, T, ID, S, P, R> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.slab
    }
}

impl<'d, T, ID: Identity, S, P: Mode, R> Deref for Table<'d, T, ID, S, P, R> {
    type Target = Slab<T, ID, Columns<'d, ID, S, P, R>>;

    fn deref(&self) -> &Self::Target {
        &self.slab
    }
}

impl<'d, T, ID: Identity, S: Store, P: Mode, R> Table<'d, T, ID, S, P, R> {
    pub(crate) fn try_entry<'a>(
        &'a mut self,
        key: impl Into<Parsed<'d, ID>>,
    ) -> Lookup<storage::Selected<'a, 'd, T, ID, S, P, R>, ID>
    where
        'd: 'a,
        R: 'a,
    {
        let key = key.into();
        Ok(self.try_row(key)?.with_key(key.target()))
    }

    pub(crate) fn try_row(
        &mut self,
        key: impl Into<Parsed<'d, ID>>,
    ) -> Lookup<Row<'_, 'd, T, ID, S, P, R>, ID> {
        let (entry, columns) = self.slab.access().try_row(key.into().parts())?;
        Ok(Row::new(entry, columns))
    }

    pub(crate) fn grant<'a>(
        &'a mut self,
        queue: &pending::Queue<'d, ID>,
        capacity: conn::Capacity,
    ) -> Result<Grant<'a, 'd, T, ID, S, P, R>, slab::Vacancy> {
        if let Some(head) = queue.claimed(capacity)
            && self.slab.access().select(head).is_err()
        {
            self.slab
                .access()
                .try_except(capacity, head.position().into_index().into())
        } else {
            self.slab.access().try_head(capacity)
        }
        .map(Grant)
    }

    pub(crate) fn finish(&self, credit: Credit<'_, 'd>) -> Option<table::Capacity> {
        let (_, (_, (_, retained))) = self.slab.columns();
        if let Some(storage) = P::credits::<R>(retained) {
            credit.detach(storage);
        }
        (!self.slab.is_empty()).then(|| self.slab.capacity())
    }

    pub(crate) fn pending(&self) -> usize {
        self.slab.columns().0.len()
    }
}

pub trait Store: Seal + Sized + sibling::Column {
    type Stash<'a>
    where
        Self: 'a;
    type Value<'a>: 'a
    where
        Self: 'a;
    type Borrow<'a>: IntoIterator<Item = slot::Occupied<'a, Self::Value<'a>, (), slot::Tagged>>
    where
        Self: 'a;

    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource>;
    fn select<'a, T, Tag: route::Tag>(
        entry: occupied::Entry<'a, T, Tag>,
        row: sibling::Row<'a, Self>,
    ) -> Slot<'a, T, Tag, Self>;
    fn split<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Stash<'a>);
    fn is_pending<T, Tag: route::Tag>(slot: &mut Slot<'_, T, Tag, Self>) -> bool;
    fn bind<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Borrow<'a>);
}

impl Store for () {
    type Stash<'a> = ();
    type Value<'a> = Infallible;
    type Borrow<'a> = iter::Empty<slot::Occupied<'a, Infallible, (), slot::Tagged>>;
    fn try_new(_: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(())
    }

    fn select<'a, T, Tag: route::Tag>(
        entry: occupied::Entry<'a, T, Tag>,
        _: sibling::Row<'a, Self>,
    ) -> Slot<'a, T, Tag, Self> {
        Slot { entry, tail: () }
    }

    fn is_pending<T, Tag: route::Tag>(_: &mut Slot<'_, T, Tag, Self>) -> bool {
        false
    }

    fn split<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Stash<'a>) {
        (slot.get_mut(), ())
    }

    fn bind<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Borrow<'a>) {
        (slot.entry.get_mut(), iter::empty())
    }
}

type Queued<'w, 'd, W, P> = Box<[mem::raw::Storage<storage::Stash<'w, 'd, W, P>>]>;

impl<'w, W: wire::Spec + 'w, P: resident::Payer + 'w> Seal for Queued<'w, '_, W, P> {}

impl<'w, 'd, W: wire::Spec + 'w, P: resident::Payer + 'w> Store for Queued<'w, 'd, W, P> {
    type Stash<'a>
        = &'a mut mem::raw::Storage<Self::Value<'a>>
    where
        Self: 'a;
    type Value<'a>
        = storage::Stash<'w, 'd, W, P>
    where
        Self: 'a;
    type Borrow<'a>
        = Option<slot::Occupied<'a, Self::Value<'a>, (), slot::Tagged>>
    where
        Self: 'a;
    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Global
            .try_blank(cap.entries().get())
            .map_err(dope_net::Resource::Allocation)
    }

    fn select<'a, T, Tag: route::Tag>(
        entry: occupied::Entry<'a, T, Tag>,
        row: sibling::Row<'a, Self>,
    ) -> Slot<'a, T, Tag, Self> {
        Slot {
            entry,
            tail: row.slot(),
        }
    }

    fn is_pending<T, Tag: route::Tag>(slot: &mut Slot<'_, T, Tag, Self>) -> bool {
        slot.tail.get().is_some()
    }

    fn split<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Stash<'a>) {
        (slot.entry.get_mut(), slot.tail)
    }

    fn bind<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Borrow<'a>) {
        let (conn, tail) = Self::split(slot);
        (conn, tail.occupied())
    }
}

pub struct Slot<'a, T, Tag: route::Tag, S: Store + 'a> {
    pub(super) entry: occupied::Entry<'a, T, Tag>,
    pub(super) tail: S::Stash<'a>,
}

impl<'a, T, Tag: route::Tag, S: Store> Deref for Slot<'a, T, Tag, S> {
    type Target = occupied::Entry<'a, T, Tag>;

    fn deref(&self) -> &Self::Target {
        &self.entry
    }
}

impl<'a, T, Tag: route::Tag, S: Store> Slot<'a, T, Tag, S> {
    pub(crate) fn into_entry(self) -> occupied::Entry<'a, T, Tag> {
        self.entry
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.entry.get_mut()
    }
}
