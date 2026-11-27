use crate::conn::stream::Count;
use crate::conn::stream::event::queue::{self, readable};
use crate::conn::stream::resident::slot::store::recv;
use crate::conn::stream::resident::{
    self,
    slot::{self, plane, store},
};
use crate::conn::stream::state::receive::credits;
use crate::conn::stream::state::resident::Table;
use crate::conn::wire::ingress::frames::{self, record, sources};
use crate::conn::{self, id, life::options};
use crate::errors::detail;
use crate::stream::{Projection, Recv};
use crate::wire::{frame, ranges::inserts, stream};
use o3::{alloc, depot};
use std::{mem, ops};

pub(in crate::conn) use active::Active;
pub(in crate::conn) use entries::{Occupied, Resolved, Slot, Vacant};
pub(in crate::conn) use loan::{Credit, Held, Loan, Merge};
pub(in crate::conn) use slots::Slots;

mod active;
mod entries;
mod loan;
pub(crate) mod ready;
mod recycle;
pub(in crate::conn) mod scope;
mod slots;
pub(crate) mod views;

pub(super) const MAX_INDEX: u32 = (1 << 30) - 2;

#[derive(Debug)]
pub(in crate::conn) struct Side;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum Delivery {
    Applied,
    Stale,
}

#[repr(transparent)]
#[derive(Clone, Copy)]
pub(in crate::conn) struct Id(slot::Id<Side>);

impl Id {
    pub(in crate::conn) fn new(id: stream::Id) -> Self {
        Self(slot::Id::new(id))
    }
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) struct Handle(id::Local<slot::Handle<Side>>);

impl Handle {
    fn from_storage(handle: slot::Handle<Side>) -> Self {
        Self(id::Local::new(handle))
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Limit(slot::Capacity);

impl Limit {
    pub(in crate::conn) const fn new(counts: [Count; 3]) -> Self {
        const { assert!(3 * conn::MAX_STREAMS <= MAX_INDEX as u64) };
        Self(slot::Capacity::new(counts))
    }
}

pub(in crate::conn) struct Map<B: Recv> {
    core: store::Pool<Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
    ranges: depot::raw::Arena<Node<B>, Tag>,
    meta: credits::Meta,
}

impl<B: Recv> Map<B> {
    pub(in crate::conn) fn try_new(
        capacity: Limit,
        ranges: options::Parts,
        meta: credits::Meta,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            core: store::Pool::try_new(capacity.0)?,
            ranges: depot::raw::Arena::try_new(ranges.get())?,
            meta,
        })
    }

    pub(in crate::conn) fn meta(&self) -> &credits::Meta {
        &self.meta
    }

    pub(in crate::conn) fn discard(&mut self) {
        for entry in self.core.values_mut() {
            let mut view = views::Write {
                entry,
                arena: &self.ranges,
            };
            view.clear();
            view.entry.buffer.assembled = B::Ready::default();
        }
    }

    pub(in crate::conn) fn mark_streams(&mut self, dir: stream::Direction) {
        self.meta.mark_streams(dir);
    }

    pub(in crate::conn) fn clear_stream(&mut self, dir: stream::Direction) {
        self.meta.clear_stream(dir);
    }

    pub(in crate::conn) fn parts(&mut self) -> Slots<'_, B> {
        Slots {
            core: &mut self.core,
            arena: &self.ranges,
        }
    }

    pub(in crate::conn) fn publish(
        live: depot::raw::Proof<(&mut Self, Handle), depot::index::Initialized<()>>,
        limit: crate::wire::varint::VarInt,
    ) {
        // SAFETY: the proof retains this same receive pool and live generation.
        let live = unsafe { live.map(|(map, handle)| (&mut map.core, *handle.0.value())) };
        let mut slot = live.into();
        slot.get_mut().state.credit.publish(limit);
    }

    pub(in crate::conn) fn find(&self, id: Id, registry: &Table) -> Option<Resolved<'_, B>> {
        let (_, slot) = registry.find::<false>(id.0.id())?;
        self.current(slot)
    }

    pub(in crate::conn) fn find_key(
        &self,
        key: resident::Key,
        registry: &Table,
    ) -> Option<Resolved<'_, B>> {
        let slot = registry.slot::<false>(key)?;
        self.current(slot)
    }

    pub(in crate::conn) fn try_find(
        &self,
        local: resident::Local,
        registry: &Table,
    ) -> Result<Option<Resolved<'_, B>>, resident::Stale> {
        Ok(registry
            .try_slot::<false>(local)?
            .and_then(|slot| self.current(slot)))
    }

    fn current(&self, slot: u32) -> Option<Resolved<'_, B>> {
        self.core.current(slot).map(|entry| Resolved {
            entry,
            arena: &self.ranges,
        })
    }

    pub(in crate::conn) fn deliver(
        &mut self,
        registry: &mut Table,
        key: resident::Key,
        event: readable::Handle,
        id: stream::Id,
    ) -> Delivery {
        let Some(slot) = registry.slot::<false>(key) else {
            return Delivery::Stale;
        };
        let Some(entry) = self.core.bind_at(slot) else {
            return Delivery::Stale;
        };
        let mut occupied = Occupied {
            entry,
            arena: &self.ranges,
        };
        if occupied.entry.id() != id {
            return Delivery::Stale;
        }
        let position = occupied.entry.position_mut();
        if *position != Some(event) {
            return Delivery::Stale;
        }
        *position = None;
        let Some(event) = registry.event::<false>().held(key, id) else {
            return Delivery::Stale;
        };
        event.release();
        Delivery::Applied
    }

    pub(in crate::conn) fn front(&mut self) -> Option<Active<'_, B>> {
        self.core.front().map(|inner| Active { inner })
    }

    pub(in crate::conn) fn wake(&mut self) {
        self.core.wake();
    }

    pub(in crate::conn) fn has_work(&self) -> bool {
        self.core.has_work()
    }

    pub(in crate::conn) fn work(&mut self) -> usize {
        self.core.work()
    }

    pub(in crate::conn) fn receive<'id, BK: sources::Backing<B>>(
        &mut self,
        table: &mut Table,
        storage: &mut scope::Storage,
        records: &record::Records<'_, '_, '_, 'id, '_, '_, '_, '_>,
        body: frame::Body<'_, 'id>,
        backing: &BK,
        segs: &mut Vec<ops::Range<u64>>,
        parts: &mut Vec<inserts::Part>,
        permit: &frames::CommitPermit<'id>,
        events: &mut queue::Permit<'_>,
    ) -> Result<(), detail::Streams> {
        table.scope(|table| {
            scope::receive(
                self, table, storage, records, body, backing, segs, parts, permit, events,
            )
        })
    }
}

const _: () = {
    assert!(mem::size_of::<Id>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Id>());
    assert!(mem::size_of::<Handle>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Handle>>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Handle>());
};
const _: () = assert!(
    std::mem::size_of::<Map<Vec<u8>>>()
        == std::mem::size_of::<
            store::Pool<Side, recv::Entry<Vec<u8>>, Option<readable::Handle>, plane::HeadOnly>,
        >() + std::mem::size_of::<depot::raw::Arena<Node<Vec<u8>>, Tag>>()
            + std::mem::size_of::<credits::Meta>()
);

pub enum Tag {}

pub struct Node<B> {
    start: u64,
    pub(in crate::conn::stream::resident::slot::store::recv::map) bytes: B,
}

impl<B: Recv> Node<B> {
    pub(in crate::conn::stream::resident::slot::store::recv::map) fn piece(
        part: inserts::Part,
        bytes: Projection<B>,
    ) -> Self {
        Self {
            start: part.start(),
            bytes: bytes.into_inner(),
        }
    }

    pub(in crate::conn::stream::resident::slot::store::recv::map) fn ready(bytes: B) -> Self {
        Self { start: 0, bytes }
    }

    pub(in crate::conn::stream::resident::slot::store::recv::map) const fn start(&self) -> u64 {
        self.start
    }

    /// The owning projection retains Part's bounded width; ready nodes start at zero.
    pub(in crate::conn::stream::resident::slot::store::recv::map) fn end(&self) -> u64 {
        self.start + self.bytes.as_ref().len() as u64
    }

    pub(in crate::conn::stream::resident::slot::store::recv::map) fn into_bytes(self) -> B {
        self.bytes
    }
}

const _: () = assert!(mem::size_of::<Node<Vec<u8>>>() == mem::size_of::<(u64, Vec<u8>)>());
