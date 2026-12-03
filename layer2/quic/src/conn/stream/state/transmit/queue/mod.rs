//! Connection-owned stream send queue.

use crate::stream::Charge;
use o3::depot::index::Initialized;

use crate::{
    conn::{
        self,
        life::options,
        output::control,
        stream::{
            self, resident,
            state::{
                resident::{Table, sides},
                streams,
                transmit::{peer, queue},
            },
        },
    },
    proto::param,
    stream::{
        outbound::{self, chunk},
        send,
    },
    wire::{stream::Direction, varint},
};
pub(in crate::conn) use credit::Credit;
pub(in crate::conn) use entry::Entry;
pub(in crate::conn) use error::Error;
use o3::depot::queue::pool;
use o3::{alloc::VecExt as _, buffer::storage::inline, depot};
use resident::slot::{self, plane, store};
use send::admit;
use std::{mem, num::NonZero};
use store::Pool;

pub(in crate::conn::stream) mod budget;
mod credit;
mod entry;
mod error;
mod occupied;
pub(in crate::conn::stream::state::transmit) use occupied::Cursor;
pub(in crate::conn) use occupied::Occupied;
pub(in crate::conn) mod plan;
pub(in crate::conn) mod recycle;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum Phase {
    Open,
    Marked,
    Sent,
    Acked,
    Reset,
}

pub(super) enum Work {
    Ready,
    Control(u8),
    Blocked(u8),
}

pub(super) const DATA: u8 = 1 << 0;
pub(super) const CONTROL: u8 = 1 << 1;
const BIDI: u8 = 1 << 2;
const UNI: u8 = 1 << 3;
pub(super) const ADVISORY: u8 = 1 << 4;

pub(super) fn mask(dir: Direction) -> u8 {
    *dir.bind(&[BIDI, UNI])
}

pub(in crate::conn) struct StopImpact {
    pub(in crate::conn) key: Option<resident::Key>,
    pub(in crate::conn) active: bool,
    pub(in crate::conn) event_slots: usize,
    pub(in crate::conn) stream_slots: usize,
}

impl StopImpact {
    pub(in crate::conn::stream) const NONE: Self = Self {
        key: None,
        active: false,
        event_slots: 0,
        stream_slots: 0,
    };
}

/// Send-map identity domain.
pub(in crate::conn) struct Side;

#[repr(transparent)]
#[derive(Clone, Copy)]
pub(in crate::conn) struct Id(slot::Id<Side>);

impl Id {
    pub(in crate::conn) fn new(id: stream::Id) -> Self {
        Self(slot::Id::new(id))
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) struct Handle(slot::Handle<Side>);

impl Handle {
    fn index(self) -> usize {
        self.0.index() as usize
    }

    fn from_storage(handle: slot::Handle<Side>) -> Self {
        Self(handle)
    }
}

pub(in crate::conn) struct Map<'d> {
    pub(in crate::conn) core: Core,
    pub(in crate::conn) data: Data<'d>,
}

type Core = Pool<Side, queue::Entry, (), plane::RoundRobin<Side>>;
type Slot<'a, P = ()> = store::Occupied<'a, Side, queue::Entry, (), plane::RoundRobin<Side>, P>;

#[repr(C)]
pub(in crate::conn) struct Data<'d> {
    lanes: pool::Lanes<chunk::Node<'d>>,
    pub(in crate::conn::stream::state::transmit) pending: usize,
    buffers: outbound::BufferCache,
    budget: budget::Budget,
    pub(super) dirty: bool,
    recheck: bool,
    waiting: u8,
    readmit: u32,
}

impl<'d> Data<'d> {
    fn reconcile<P>(&mut self, work: Work, slot: &mut Slot<'_, P>) {
        let active = match work {
            Work::Ready => {
                self.dirty = true;
                true
            }
            Work::Control(reason) => {
                self.waiting |= reason;
                true
            }
            Work::Blocked(reason) => {
                self.waiting |= reason;
                false
            }
        };
        slot.set_active(active);
    }
}

pub(in crate::conn) enum Preparation {
    Create,
    Live,
}

impl Preparation {
    pub(in crate::conn) fn new(stream: streams::Relative) -> Self {
        if stream.is_local() {
            Self::Live
        } else {
            Self::Create
        }
    }
}

pub(in crate::conn::stream) fn prepare<'a>(
    core: &'a mut Core,
    id: Id,
    key: Option<resident::Key>,
    credit: varint::VarInt,
    mode: Preparation,
    table: &mut Table,
) -> Result<Option<(resident::Key, Slot<'a>)>, stream::Error> {
    let side = match key {
        Some(key) => match table
            .side::<true>()
            .try_exact(resident::Local::new(id.0.id(), key))
        {
            Ok(side) => side,
            Err(_) => return Ok(None),
        },
        None => table.side::<true>().claim(id.0.id()),
    };
    match side {
        sides::Entry::Occupied(resident) => {
            let key = resident.key();
            let entry = core
                .bind_at(resident.slot())
                .ok_or(stream::Error::Capacity)?;
            Ok(Some((key, entry)))
        }
        sides::Entry::Vacant(vacant) if matches!(mode, Preparation::Create) => {
            insert(core, vacant, id, credit).map(Some)
        }
        sides::Entry::Vacant(vacant) => {
            vacant.release();
            Ok(None)
        }
        sides::Entry::Unavailable if matches!(mode, Preparation::Live) => Ok(None),
        sides::Entry::Unavailable => Err(stream::Error::Capacity),
    }
}

pub(super) fn live<'a>(
    core: &'a mut Core,
    local: resident::Local,
    credit: varint::VarInt,
    mode: Preparation,
    table: &mut Table,
) -> Result<Option<Slot<'a>>, resident::Error> {
    match table
        .side::<true>()
        .try_exact(local)
        .map_err(resident::Error::Stale)?
    {
        sides::Entry::Occupied(resident) => {
            let entry = core
                .bind_at(resident.slot())
                .ok_or(resident::Error::Stream(stream::Error::Capacity))?;
            Ok(Some(entry))
        }
        sides::Entry::Vacant(vacant) if matches!(mode, Preparation::Create) => {
            let (_, entry) = insert(core, vacant, Id::new(local.id()), credit)
                .map_err(resident::Error::Stream)?;
            Ok(Some(entry))
        }
        sides::Entry::Vacant(vacant) => {
            vacant.release();
            Ok(None)
        }
        sides::Entry::Unavailable => Err(resident::Error::Stream(stream::Error::Capacity)),
    }
}

fn insert<'a>(
    core: &'a mut Core,
    vacant: sides::Vacant<'_, true>,
    id: Id,
    credit: varint::VarInt,
) -> Result<(resident::Key, Slot<'a>), stream::Error> {
    let Some(entry) = core.vacant(id.0).insert(credit) else {
        vacant.release();
        return Err(stream::Error::Capacity);
    };
    let key = vacant.key();
    vacant.bind(entry.handle());
    Ok((key, entry))
}

impl<'d> Map<'d> {
    pub(in crate::conn) fn try_new(
        limits: &options::Limits,
        capacity: slot::Capacity,
    ) -> Result<Self, queue::Error> {
        let plan = pool::Plan::new(limits.send_parts().get(), capacity.get())
            .map_err(queue::Error::Plan)?;
        let lanes = pool::Lanes::try_new(plan).map_err(queue::Error::Alloc)?;
        Ok(Self {
            core: Pool::try_new(capacity).map_err(queue::Error::Alloc)?,
            data: Data {
                lanes,
                pending: 0,
                buffers: outbound::BufferCache::new(),
                budget: budget::Budget::new(
                    limits.send_bytes(),
                    limits.resident(),
                    limits.send_parts(),
                ),
                dirty: false,
                recheck: false,
                waiting: 0,
                readmit: 0,
            },
        })
    }

    pub(in crate::conn::stream::state::transmit) fn copy(
        &mut self,
        id: stream::Id,
        bytes: &[u8],
        params: Option<&param::Set>,
        relative: streams::Relative,
        registry: &mut Table,
    ) -> Result<(), stream::Error> {
        use o3::depot::capacity::Shortage;

        let Self { core, data } = self;
        let mut charge;
        let entry = match registry.find::<true>(id) {
            Some((_, slot)) => {
                let entry = match core.bind_at(slot) {
                    Some(entry) => entry,
                    None => {
                        if relative.is_local() {
                            return Err(stream::Error::Discarded(admit::Cause::Retired));
                        }
                        data.budget.admit(Charge::for_copy(bytes))?;
                        return Err(stream::Error::Capacity);
                    }
                };
                entry.get().open().map_err(stream::Error::Discarded)?;
                charge = Charge::for_copy(bytes);
                data.budget.admit(charge)?;
                entry
            }
            None => {
                if relative.is_local() {
                    return Err(stream::Error::Discarded(admit::Cause::Retired));
                }
                charge = Charge::for_copy(bytes);
                data.budget.admit(charge)?;
                let credit = Entry::limit(params, relative);
                let Some((_, entry)) = prepare(
                    core,
                    Id::new(id),
                    None,
                    credit,
                    Preparation::Create,
                    registry,
                )?
                else {
                    return Err(stream::Error::Discarded(admit::Cause::Retired));
                };
                entry
            }
        };
        let mut occupied = Occupied { entry, data };
        let (_, entry, mut chunks, pending, budget, buffers) = occupied.split();
        let Some(append) = entry.pending.try_extend(bytes.len() as u64) else {
            return Err(stream::Error::ValueOutOfRange);
        };
        let Some(next) = pending.checked_add(bytes.len()) else {
            return Err(stream::Error::ValueOutOfRange);
        };
        let Some(vacant) = chunks.vacant() else {
            return Err(stream::Error::Chunks(Shortage {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
        };
        match inline::Bytes::from_slice(bytes) {
            Ok(buffer) => vacant.append(send::Buffer::Inline(buffer)),
            Err(_) => {
                let fitting = buffers
                    .slots
                    .iter_mut()
                    .filter(|slot| {
                        slot.as_ref()
                            .is_some_and(|buffer| buffer.capacity() >= bytes.len())
                    })
                    .min_by_key(|slot| slot.as_ref().map(Vec::capacity));
                let mut buffer = match fitting.and_then(Option::take) {
                    Some(buffer) => buffer,
                    None => match Vec::try_new(bytes.len()) {
                        Ok(buffer) => buffer,
                        Err(error) => {
                            return Err(stream::Error::Allocation {
                                error,
                                requested: bytes.len(),
                            });
                        }
                    },
                };
                charge.resident_bytes = buffer.capacity();
                // SAFETY: the selected cached capacity or fresh exact allocation
                // covers bytes.len(). This exclusive owner is disjoint from the
                // input; replacing u8 needs no destruction. Copy initializes the
                // prefix before its length and final slot are published.
                unsafe {
                    buffer
                        .as_mut_ptr()
                        .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
                    buffer.set_len(bytes.len());
                }
                vacant.append(send::Buffer::Copied(send::Copied(buffer)));
            }
        }
        budget.commit(charge, buffers);
        entry.append(append, send::Boundary::More);
        *pending = next;
        occupied.refresh(true);
        Ok(())
    }

    pub(in crate::conn) fn find(&self, id: stream::Id, registry: &Table) -> Option<&queue::Entry> {
        let (_, slot) = registry.find::<true>(id)?;
        self.core.current(slot).map(|entry| entry.value())
    }

    pub(in crate::conn) fn find_key(
        &self,
        key: resident::Key,
        registry: &Table,
    ) -> Option<&queue::Entry> {
        let slot = registry.slot::<true>(key)?;
        self.core.current(slot).map(|entry| entry.value())
    }

    pub(in crate::conn::stream::state::transmit) fn bind(
        &mut self,
        id: stream::Id,
        registry: &Table,
    ) -> Option<(resident::Key, Occupied<'_, 'd>)> {
        let (key, slot) = registry.find::<true>(id)?;
        let entry = self.core.bind_at(slot)?;
        if entry.id() != id {
            return None;
        }
        Some((
            key,
            Occupied {
                entry,
                data: &mut self.data,
            },
        ))
    }

    pub(in crate::conn) fn occupied(&mut self, handle: Handle) -> Option<Occupied<'_, 'd>> {
        self.core.occupied(handle.0).map(|entry| Occupied {
            entry,
            data: &mut self.data,
        })
    }

    pub(in crate::conn) fn pending(&self) -> usize {
        self.data.pending
    }

    pub(in crate::conn) fn vacancy(&self) -> usize {
        self.core.available()
    }

    pub(in crate::conn) fn charge(&self) -> &Charge {
        &self.data.budget.used
    }

    pub(in crate::conn) fn cached(&self) -> usize {
        self.data.buffers.resident()
    }

    pub(in crate::conn::stream::state::transmit) fn wake(&mut self, reason: u8) {
        self.data.recheck |= self.data.waiting & reason != 0;
    }

    pub(in crate::conn::stream::state::transmit) fn has_work(
        &self,
        control: &control::Pending,
        permit: bool,
    ) -> bool {
        self.data.readmit != 0
            || self.data.recheck
            || (self.core.length() != 0
                && (self.data.dirty
                    || (self.data.waiting & CONTROL != 0
                        && permit
                        && control.storage.available().raw() != 0)))
    }

    pub(in crate::conn::stream::state::transmit) fn retain(
        &mut self,
        window: &[Handle],
        peer: &peer::Peer,
        control: &control::Pending,
        permit: bool,
    ) {
        for handle in window {
            let Some(mut entry) = self.core.occupied(handle.0) else {
                continue;
            };
            self.data
                .reconcile(entry.get().work(peer, control, permit), &mut entry);
        }
    }

    pub(in crate::conn::stream::state::transmit) fn snapshot(
        &mut self,
        out: &mut Vec<Handle>,
        left: &mut u32,
        control: &mut control::Pending,
        peer: &peer::Peer,
        mut quota: usize,
        permit: bool,
        admit: &stream::Local,
    ) -> Result<(), control::Admission> {
        let local = admit.next[0].initiator();
        let allowed = admit.all_allowed();
        out.clear();
        if self.data.waiting & CONTROL != 0 && permit && control.storage.available().raw() != 0 {
            self.data.dirty = true;
            self.data.waiting &= !CONTROL;
        }
        if self.data.readmit == 0 && mem::take(&mut self.data.recheck) {
            self.data.readmit = self.core.slot_count();
            self.data.waiting = 0;
        }
        let recheck = self
            .data
            .readmit
            .min(conn::STREAM_SCHEDULE_WORK_LIMIT as u32);
        for _ in 0..recheck {
            self.data.readmit -= 1;
            let Some(mut entry) = self.core.bind_at(self.data.readmit) else {
                continue;
            };
            if allowed || admit.allows(streams::Relative::new(entry.id(), local)) {
                self.data
                    .reconcile(entry.get().work(peer, control, permit), &mut entry);
            } else {
                self.data.waiting |= mask(entry.id().direction());
                entry.set_active(false);
            }
        }
        if *left == 0 {
            if !mem::take(&mut self.data.dirty) {
                return Ok(());
            }
            *left = self.core.restart();
        }
        quota = quota.min(control.storage.available().get());
        let work = (*left as usize).min(conn::STREAM_SCHEDULE_WORK_LIMIT);
        for _ in 0..work {
            let Some(mut active) = self.core.active() else {
                *left = 0;
                break;
            };
            let id = active.id();
            let remove = if allowed || admit.allows(streams::Relative::new(id, local)) {
                match active.get_mut().deferred() {
                    Some((reset, size)) if quota != 0 => {
                        reset.try_queue(control, id, size)?;
                        quota -= 1;
                        true
                    }
                    Some(_) => {
                        if permit {
                            if control.storage.available().raw() == 0 {
                                self.data.waiting |= CONTROL;
                            } else {
                                self.data.dirty = true;
                            }
                        }
                        false
                    }
                    None => {
                        out.push(Handle::from_storage(active.handle()));
                        false
                    }
                }
            } else {
                self.data.waiting |= mask(id.direction());
                true
            };
            let wrapped = active.advance();
            if remove {
                active.deactivate();
            }
            *left -= 1;
            if wrapped {
                *left = 0;
                break;
            }
        }
        Ok(())
    }
}

// SAFETY: Live retains the original composite owner, generation and operation;
// both disjoint field loans remain in the resulting occupied capability.
unsafe impl<'a, 'd, P> depot::raw::Project<Handle, P> for &'a mut Map<'d> {
    type Output = Occupied<'a, 'd, P>;

    unsafe fn project(self, handle: Handle) -> Self::Output {
        use o3::depot;

        let entry =
            unsafe { depot::raw::Proof::<(_, _), Initialized<P>>::new((&mut self.core, handle.0)) }
                .into();
        Occupied {
            entry,
            data: &mut self.data,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Occupied<'static, 'static>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Id>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Id>());
    assert!(mem::size_of::<Handle>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Handle>>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Handle>());
};
const _: () = assert!(
    mem::size_of::<Map<'static>>()
        == mem::size_of::<Pool<Side, queue::Entry, (), plane::RoundRobin<Side>>>()
            + mem::size_of::<Data<'static>>()
);
