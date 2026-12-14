use crate::conn::output::{control, delivery};
use crate::conn::scope::Access;
use crate::conn::stream::event::queue::readable;
use crate::conn::stream::resident::slot::store::recv;
use crate::conn::stream::resident::{
    self,
    slot::{self, store},
};
use crate::conn::stream::state::receive::credits;
use crate::conn::stream::state::resident::{events, sides, table::Table};
use crate::conn::stream::{
    Streams,
    recv::credit,
    state::{Local, State, receive, streams},
};
use crate::conn::{self, id, life::options};
use crate::stream::{Projection, Recv};
use crate::wire::varint::VarInt;
use crate::wire::{
    ranges::inserts,
    stream::{self, Id},
};
use entries::Attached;
use o3::alloc;
use recv::state::Signal;
use std::{mem, num::NonZero};

pub(in crate::conn) use entries::{Occupied, Resolved, Slot};
pub(in crate::conn) use loans::{Credit, Held};
pub(crate) use sealed::queue::Queue;
pub(in crate::conn) use storage::Storage;

mod entries;
mod loans;
mod recycle;
mod sealed;
mod storage;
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) struct Handle(pub(in crate::conn::stream) id::Local<slot::Handle<Side>>);

impl Handle {
    fn from_storage(handle: slot::Handle<Side>) -> Self {
        Self(id::Local::new(handle))
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Limit(slot::Capacity);

impl Limit {
    pub(in crate::conn) const fn new(counts: [conn::StreamCount; 3]) -> Self {
        const { assert!(3 * conn::MAX_STREAMS <= MAX_INDEX as u64) };
        Self(slot::Capacity::new(counts))
    }
}

pub(in crate::conn) struct Map<B: Recv> {
    pub(in crate::conn::stream) core: store::Pool<recv::Entry<B>>,
    pub(in crate::conn::stream) meta: credits::Meta,
}

impl<B: Recv> Map<B> {
    pub(in crate::conn) fn try_new(
        capacity: Limit,
        ranges: options::Parts,
        meta: credits::Meta,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            core: store::Pool::try_new(capacity.0, ranges.get())?,
            meta,
        })
    }

    pub(in crate::conn) fn meta(&self) -> &credits::Meta {
        &self.meta
    }

    pub(in crate::conn) fn discard(&mut self) {
        for row in self.core.nodes.writes() {
            let mut view = views::Write { row };
            view.clear();
            view.entry().buffer.assembled = B::Ready::default();
        }
    }

    pub(in crate::conn) fn available(&self) -> usize {
        self.core.available()
    }

    pub(in crate::conn) fn get(&mut self, id: Id, registry: &Table) -> Option<Occupied<'_, B>> {
        self.at(registry.find::<false>(id)?.1)
    }

    pub(in crate::conn) fn try_get(
        &mut self,
        local: resident::Local,
        table: &Table,
    ) -> Result<Option<Occupied<'_, B>>, resident::Stale> {
        Ok(table
            .try_slot::<false>(local)?
            .and_then(|slot| self.at(slot)))
    }

    pub(in crate::conn) fn prepared<'a>(
        &'a mut self,
        id: Id,
        key: Option<resident::Key>,
        registry: &'a mut Table,
    ) -> Slot<'a, B> {
        let Some((side, index)) = sides::State::new(registry).prepared(id, key) else {
            return Slot::Vacant;
        };
        match self.at(index) {
            Some(slot) => Slot::Occupied(Attached { slot, side }),
            None => Slot::Unavailable,
        }
    }

    pub(in crate::conn) fn bind<'a>(
        &'a mut self,
        id: Id,
        side: sides::Entry<'a, false>,
    ) -> Option<Attached<'a, B>> {
        let (slot, side) = match side {
            sides::Entry::Occupied(side, index) => (self.at(index)?, side),
            sides::Entry::Vacant(side) => {
                let Some(entry) = self.core.insert(id, ()) else {
                    side.release();
                    return None;
                };
                let side = side.bind(entry.handle());
                (Occupied { entry }, side)
            }
            sides::Entry::Unavailable => return None,
        };
        Some(Attached { slot, side })
    }

    fn at(&mut self, slot: u32) -> Option<Occupied<'_, B>> {
        Some(Occupied {
            entry: self.core.bind_at(slot)?,
        })
    }

    fn retained(&mut self, handle: Handle) -> Occupied<'_, B> {
        Occupied {
            entry: self.core.retained(*handle.0.value()),
        }
    }

    pub(in crate::conn) fn publish(&mut self, handle: Handle, limit: VarInt) {
        self.retained(handle)
            .entry
            .get_mut()
            .state
            .credit
            .publish(limit);
    }

    pub(in crate::conn) fn current(&self, slot: u32) -> Option<Resolved<'_, B>> {
        let entry = self.core.nodes.view(slot as usize)?;
        (!entry.get().vacancy.is_free()).then_some(Resolved { entry })
    }

    pub(in crate::conn) fn deliver(
        &mut self,
        registry: &mut Table,
        key: resident::Key,
        event: readable::Handle,
        id: stream::Id,
    ) -> Delivery {
        let Some((row, slot)) = registry.recv_row(key, id) else {
            return Delivery::Stale;
        };
        let Some(mut entry) = self.core.bind_at(slot) else {
            return Delivery::Stale;
        };
        if entry.id() != id {
            return Delivery::Stale;
        }
        let position = entry.position_mut();
        if *position != Some(event) {
            return Delivery::Stale;
        }
        *position = None;
        let Some(event) = events::Held::<false>::from_row(row) else {
            return Delivery::Stale;
        };
        event.release();
        Delivery::Applied
    }

    pub(in crate::conn) fn drain(
        &mut self,
        local: stream::Initiator,
        admit: &Local,
        limits: &receive::Limits,
        ctrl: &mut control::State,
        left: usize,
    ) -> Result<(), control::Admission> {
        let allowed = admit.all_allowed();
        for _ in 0..self.core.work().min(left) {
            let Some(mut row) = self.core.front() else {
                break;
            };
            let id = row.id();
            let relative = streams::Relative::new(id, local);
            if !allowed && !admit.allows(relative) {
                row.move_to_back();
                continue;
            }
            let signal = if let Signal::Stop(code) = row.get_mut().state.signal {
                Signal::Stopped(
                    ctrl.storage
                        .try_insert(delivery::Control::StopSending(id, code))?,
                )
            } else {
                let handle = Handle::from_storage(row.handle());
                let limit = row.get_mut().state.credit.desired(limits.credit(relative));
                Signal::Limit(Some(
                    ctrl.storage
                        .try_insert(delivery::Control::MaxStreamData(id, handle, limit))?,
                ))
            };
            row.get_mut().state.signal = signal;
            row.complete();
        }
        Ok(())
    }

    pub(in crate::conn) fn wake(&mut self) {
        self.core.wake();
    }
}

pub(in crate::conn::stream) fn release<
    'conn,
    'd,
    const CONNECTION: bool,
    const DOMAIN: u8,
    B: Recv,
    const TRACKED: usize,
    Z,
>(
    credit: credit::Credit<'conn, CONNECTION, Z>,
    access: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
) {
    let credit = credit.credit;
    if let Some(bytes) = NonZero::new(credit.bytes) {
        let conn = &mut access.machine;
        let ctrl = &mut conn.protocol.control;
        let Streams { state, events } = &mut conn.streams;
        let local = state.local();
        let State {
            resident: table,
            receive: recv,
            ..
        } = state;
        let starts = recv.initial_stream_data;
        let slot = recv.map.retained(credit.handle);
        let id = slot.id();
        let base = starts.credit(streams::Relative::new(id, local));
        let free = bytes.get() as u64;
        let done = slot.finish::<false>(base, free, ctrl, table, events);
        state.finish_recv::<CONNECTION>(free, done.break_value(), ctrl);
    }
}

const _: () = {
    assert!(mem::size_of::<Handle>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Handle>>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Handle>());
};
const _: () = assert!(
    std::mem::size_of::<Map<Vec<u8>>>()
        == std::mem::size_of::<store::Pool<recv::Entry<Vec<u8>>>>()
            + std::mem::size_of::<credits::Meta>()
);

type Row<B> = slot::Node<recv::Entry<B>, Option<readable::Handle>>;
type Lane<B> = <<B as Recv>::Ready as Queue<B>>::Lane;

pub struct Node<B> {
    start: u64,
    bytes: B,
}

impl<B> AsRef<u64> for Node<B> {
    fn as_ref(&self) -> &u64 {
        &self.start
    }
}

impl<B: Recv> Node<B> {
    fn piece(part: inserts::Part, bytes: Projection<B>) -> Self {
        Self {
            start: part.start(),
            bytes: bytes.into_inner(),
        }
    }

    fn ready(bytes: B) -> Self {
        Self { start: 0, bytes }
    }

    /// The owning projection retains Part's bounded width; ready nodes start at zero.
    fn end(&self) -> u64 {
        self.start + self.bytes.as_ref().len() as u64
    }
}

const _: () = assert!(mem::size_of::<Node<Vec<u8>>>() == mem::size_of::<(u64, Vec<u8>)>());
