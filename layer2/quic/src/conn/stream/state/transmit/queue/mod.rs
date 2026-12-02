//! Connection-owned stream send queue.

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
    stream::outbound::{self, chunk},
    wire::varint,
};
pub(in crate::conn) use credit::Credit;
pub(in crate::conn) use entry::Entry;
pub(in crate::conn) use error::Error;
use o3::depot;
use o3::depot::queue::pool;
use resident::slot::{self, plane, store};
use std::mem;
use store::Pool;

mod budget;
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

pub(super) fn stream_wait(direction: crate::wire::stream::Direction) -> u8 {
    *direction.bind(&[BIDI, UNI])
}

pub(in crate::conn) struct StopImpact {
    pub(in crate::conn) key: Option<resident::Key>,
    pub(in crate::conn) active: bool,
    pub(in crate::conn) event_slots: usize,
    pub(in crate::conn) stream_slots: usize,
}

impl StopImpact {
    pub(super) const NONE: Self = Self {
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
    pub(super) core: Core,
    pub(super) data: Data<'d>,
}

type Core = Pool<Side, queue::Entry, (), plane::RoundRobin<Side>>;
type Slot<'a, P = ()> = store::Occupied<'a, Side, queue::Entry, (), plane::RoundRobin<Side>, P>;

impl Core {
    pub(super) fn try_prepared(
        &mut self,
        id: Id,
        key: Option<resident::Key>,
        credit: varint::VarInt,
        mode: Preparation,
        table: &mut Table,
    ) -> Result<Option<(resident::Key, Slot<'_>)>, stream::Error> {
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
                let entry = self
                    .bind_at(resident.slot())
                    .ok_or(stream::Error::Capacity)?;
                Ok(Some((key, entry)))
            }
            sides::Entry::Vacant(vacant) if matches!(mode, Preparation::Create) => {
                self.try_insert(vacant, id, credit).map(Some)
            }
            sides::Entry::Vacant(vacant) => {
                vacant.release();
                Ok(None)
            }
            sides::Entry::Unavailable if matches!(mode, Preparation::Live) => Ok(None),
            sides::Entry::Unavailable => Err(stream::Error::Capacity),
        }
    }

    pub(super) fn try_live(
        &mut self,
        local: resident::Local,
        credit: varint::VarInt,
        mode: Preparation,
        table: &mut Table,
    ) -> Result<Option<Slot<'_>>, resident::Error> {
        match table
            .side::<true>()
            .try_exact(local)
            .map_err(resident::Error::Stale)?
        {
            sides::Entry::Occupied(resident) => {
                let entry = self
                    .bind_at(resident.slot())
                    .ok_or(resident::Error::Stream(stream::Error::Capacity))?;
                Ok(Some(entry))
            }
            sides::Entry::Vacant(vacant) if matches!(mode, Preparation::Create) => {
                let (_, entry) = self
                    .try_insert(vacant, Id::new(local.id()), credit)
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

    fn try_insert(
        &mut self,
        vacant: sides::Vacant<'_, true>,
        id: Id,
        credit: varint::VarInt,
    ) -> Result<(resident::Key, Slot<'_>), stream::Error> {
        let Some(entry) = self.vacant(id.0).insert(credit) else {
            vacant.release();
            return Err(stream::Error::Capacity);
        };
        let key = vacant.key();
        vacant.bind(entry.handle());
        Ok((key, entry))
    }
}

#[repr(C)]
pub(super) struct Data<'d> {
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
    fn reconcile(&mut self, work: Work) -> bool {
        match work {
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
        }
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

    pub(in crate::conn) fn wire_bytes(&self) -> usize {
        self.data.budget.used.wire_bytes
    }

    pub(in crate::conn) fn resident(&self) -> usize {
        self.data.budget.used.resident_bytes + self.data.buffers.resident()
    }

    pub(in crate::conn) fn active_bytes(&self) -> usize {
        self.data.budget.used.resident_bytes
    }

    pub(in crate::conn) fn cached(&self) -> usize {
        self.data.buffers.resident()
    }

    pub(in crate::conn) fn segments(&self) -> usize {
        self.data.budget.used.segments
    }

    pub(in crate::conn::stream::state::transmit) fn wake(&mut self, reason: u8) {
        self.data.recheck |= self.data.waiting & reason != 0;
    }

    pub(in crate::conn::stream::state::transmit) fn has_work(
        &self,
        control: &control::Pending,
        can_control: bool,
    ) -> bool {
        self.data.readmit != 0
            || self.data.recheck
            || (self.core.length() != 0
                && (self.data.dirty
                    || (self.data.waiting & CONTROL != 0
                        && can_control
                        && control.available().raw() != 0)))
    }

    pub(in crate::conn::stream::state::transmit) fn retain(
        &mut self,
        window: &[Handle],
        peer: &peer::Peer,
        control: &control::Pending,
        can_control: bool,
    ) {
        for handle in window {
            let Some(mut entry) = self.core.occupied(handle.0) else {
                continue;
            };
            let active = self
                .data
                .reconcile(entry.get().work(peer, control, can_control));
            entry.set_active(active);
        }
    }

    pub(in crate::conn::stream::state::transmit) fn snapshot(
        &mut self,
        out: &mut Vec<Handle>,
        remaining: &mut u32,
        control: &mut control::Pending,
        peer: &peer::Peer,
        mut quota: usize,
        can_control: bool,
        admit: &stream::Local,
    ) -> Result<(), control::Admission> {
        let local = admit.next[0].initiator();
        let allowed = admit.all_allowed();
        out.clear();
        if self.data.waiting & CONTROL != 0 && can_control && control.available().raw() != 0 {
            self.data.dirty = true;
            self.data.waiting &= !CONTROL;
        }
        if self.data.readmit == 0 && mem::take(&mut self.data.recheck) {
            self.data.readmit = self.core.slot_count();
            // Visited blockers republish reasons; unvisited slots see the latest limits.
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
                let active = self
                    .data
                    .reconcile(entry.get().work(peer, control, can_control));
                entry.set_active(active);
            } else {
                self.data.waiting |= stream_wait(entry.id().direction());
                entry.set_active(false);
            }
        }
        if *remaining == 0 {
            if !mem::take(&mut self.data.dirty) {
                return Ok(());
            }
            *remaining = self.core.restart();
        }
        quota = quota.min(control.available().get());
        let work = (*remaining as usize).min(conn::STREAM_SCHEDULE_WORK_LIMIT);
        for _ in 0..work {
            let Some(mut active) = self.core.active() else {
                *remaining = 0;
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
                        if can_control {
                            if control.available().raw() == 0 {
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
                self.data.waiting |= stream_wait(id.direction());
                true
            };
            let wrapped = active.advance();
            if remove {
                active.deactivate();
            }
            *remaining -= 1;
            if wrapped {
                *remaining = 0;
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
