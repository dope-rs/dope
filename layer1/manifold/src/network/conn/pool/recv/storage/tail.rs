use std::{convert::Infallible, iter, ops::Deref};

use dope_core::driver::{
    self,
    life::finish::Credit,
    route::{
        self, Identity,
        indices::SlotIndex,
        table::{self, Slab, borrows, conn, entries::occupied},
    },
    settings,
};
use o3::{
    alloc::BoxSliceExt,
    buffer::resident,
    depot::{arena::slab, queue::indexed::fifo},
    mem,
};

use crate::network::{
    conn::pool::{
        Key, Keyspace, Lookup, pending,
        recv::{
            self,
            storage::{self, Seal, Stored},
        },
    },
    wire,
};

pub struct Table<T, Tag: route::Tag, S, R> {
    pub(crate) slab: Slab<T, Tag>,
    pub(super) tail: S,
    pub(super) storage: R,
}

impl<T, Tag: route::Tag, S, R> Table<T, Tag, S, R> {
    pub(crate) fn access(&mut self) -> borrows::Access<'_, T, Tag> {
        self.slab.access()
    }
}

impl<T, Tag: route::Tag, S, R> Deref for Table<T, Tag, S, R> {
    type Target = Slab<T, Tag>;

    fn deref(&self) -> &Self::Target {
        &self.slab
    }
}

impl<T, ID: Identity, S: Store> Table<T, ID, S, conn::Capacity> {
    pub(crate) fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(Self {
            slab: Slab::try_new(cap.into()).map_err(dope_net::Resource::Allocation)?,
            tail: S::try_new(cap)?,
            storage: cap,
        })
    }

    pub(crate) fn try_storage<'d, P: storage::raw::Mode, R>(
        self,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> Result<Stored<'d, T, ID, S, P, R>, dope_net::Resource> {
        let cap = self.storage;
        let storage = P::try_storage::<R>(cap, bufs, driver)?;
        let rearm = fifo::List::try_count(table::Capacity::from(cap))
            .map_err(dope_net::Resource::Allocation)?;
        Ok(Table {
            slab: self.slab,
            tail: self.tail,
            storage: recv::State { storage, rearm },
        })
    }
}

impl<'d, T, ID: Identity, S, P: storage::raw::Mode, R> Table<T, ID, S, recv::State<'d, P, R>> {
    pub(crate) fn try_entry<'a>(
        &'a mut self,
        key: Key<'d, ID>,
    ) -> Lookup<storage::Selected<'a, 'd, T, ID, S, P, R>, ID>
    where
        'd: 'a,
        R: 'a,
    {
        Ok(self.try_row(key)?.with_key(key))
    }

    pub(crate) fn try_row(
        &mut self,
        key: Key<'d, ID>,
    ) -> Lookup<storage::Current<'_, 'd, T, ID, S, P, R>, ID> {
        let entry = self.slab.access().try_occupied(key.parts())?;
        Ok(storage::raw::Row {
            entry,
            tail: &mut self.tail,
            storage: &mut self.storage,
        })
    }

    pub(crate) fn rows(
        &mut self,
    ) -> storage::raw::Row<'_, borrows::Access<'_, T, ID>, S, recv::State<'d, P, R>> {
        storage::raw::Row {
            entry: self.slab.access(),
            tail: &mut self.tail,
            storage: &mut self.storage,
        }
    }

    pub(crate) fn grant<'a>(
        &'a mut self,
        queue: &pending::Queue<'d, ID>,
        capacity: conn::Capacity,
    ) -> Result<storage::Grant<'a, 'd, T, ID, S, P, R>, slab::Vacancy> {
        let entry = queue.grant(&mut self.slab, capacity)?;
        Ok(storage::raw::Row {
            entry,
            tail: &mut self.tail,
            storage: &mut self.storage,
        })
    }

    pub(crate) fn finish(&self, credit: Credit<'_, 'd>) -> Option<table::Capacity> {
        if let Some(storage) = P::credits::<R>(&self.storage.storage) {
            credit.detach(storage);
        }
        (!self.slab.is_empty()).then(|| self.slab.capacity())
    }

    pub(crate) fn pending(&self) -> usize {
        self.storage.rearm.len()
    }
}

pub trait Store: Seal + Sized {
    type Stash<'a>
    where
        Self: 'a;
    type Value<'a>: 'a
    where
        Self: 'a;
    type Borrow<'a>: IntoIterator<Item = mem::raw::Occupied<'a, Self::Value<'a>>>
    where
        Self: 'a;

    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource>;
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
    type Borrow<'a> = iter::Empty<mem::raw::Occupied<'a, Infallible>>;
    fn try_new(_: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(())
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

pub struct Queued<'w, 'd: 'w, W: wire::Spec + 'w, P: resident::Payer + 'w> {
    pub(super) chunks: Box<[mem::raw::Storage<storage::Stash<'w, 'd, W, P>>]>,
}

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
        = Option<mem::raw::Occupied<'a, Self::Value<'a>>>
    where
        Self: 'a;
    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(Self {
            chunks: Box::try_blank(cap.entries().get()).map_err(dope_net::Resource::Allocation)?,
        })
    }

    fn is_pending<T, Tag: route::Tag>(slot: &mut Slot<'_, T, Tag, Self>) -> bool {
        Self::split(slot).1.get().is_some()
    }

    fn split<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Stash<'a>) {
        let (entry, chunk) = storage::raw::split(slot);
        (entry.get_mut(), chunk)
    }

    fn bind<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Borrow<'a>) {
        let (conn, tail) = Self::split(slot);
        (conn, tail.occupied())
    }
}

pub struct Slot<'a, T, Tag: route::Tag, S> {
    pub(super) entry: occupied::Entry<'a, T, Tag>,
    pub(super) tail: &'a mut S,
}

impl<'a, T, Tag: route::Tag, S> Deref for Slot<'a, T, Tag, S> {
    type Target = occupied::Entry<'a, T, Tag>;

    fn deref(&self) -> &Self::Target {
        &self.entry
    }
}

impl<'a, T, Tag: route::Tag, S> Slot<'a, T, Tag, S> {
    pub(crate) fn into_entry(self) -> occupied::Entry<'a, T, Tag> {
        self.entry
    }

    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.entry.get_mut()
    }
}

impl<'a, 'd: 'a, T, ID: Identity, S> Slot<'a, T, ID, S> {
    pub(crate) fn at<P: storage::raw::Mode, R: 'a>(
        table: &'a mut Stored<'d, T, ID, S, P, R>,
        keys: Keyspace<'d, ID>,
        index: SlotIndex,
    ) -> Option<storage::Selected<'a, 'd, T, ID, S, P, R>> {
        let entry = table.slab.access().at(index)?;
        Some(
            storage::raw::Row {
                entry,
                tail: &mut table.tail,
                storage: &mut table.storage,
            }
            .select(keys),
        )
    }
}
