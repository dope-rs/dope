//! Connection-owned stream send queue.

use crate::stream::Charge;
use o3::depot::index::Initialized;

use crate::{
    conn::{
        life::options,
        output::control,
        stream::{
            self, resident,
            state::{
                resident::{sides, table::Table},
                streams,
                transmit::queue,
            },
        },
    },
    errors,
    proto::param,
    stream::{outbound, send},
    wire::{stream::Direction, varint},
};
use control::{kind, owner};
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
mod schedule;
pub(in crate::conn::stream) use occupied::Cursor;
pub(in crate::conn) use occupied::Occupied;
mod target;
pub(in crate::conn) use target::Target;
pub(in crate::conn) mod recycle;

pub(in crate::conn) enum Phase {
    Open,
    Marked,
    Sent,
    Acked,
    Deferred(errors::Code),
    Reset {
        code: errors::Code,
        owner: owner::Key<kind::ResetStream>,
    },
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
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) struct Handle(pub(in crate::conn::stream) slot::Handle<Side>);

impl Handle {
    pub(in crate::conn::stream) fn index(self) -> usize {
        self.0.index() as usize
    }

    pub(in crate::conn::stream) fn from_storage(handle: slot::Handle<Side>) -> Self {
        Self(handle)
    }
}

pub struct Map<'d> {
    pub(in crate::conn) core: Core,
    pub(in crate::conn) data: Data<'d>,
}

use crate::conn::stream::{Core, Slot};

#[repr(C)]
pub(in crate::conn) struct Data<'d> {
    pub(in crate::conn::stream) lanes: pool::Lanes<send::Buffer<'d>>,
    pub(in crate::conn::stream) pending: usize,
    pub(in crate::conn::stream) buffers: outbound::BufferCache,
    pub(in crate::conn::stream) budget: budget::Budget,
    pub(super) schedule: schedule::Schedule,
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
    id: stream::Id,
    key: Option<resident::Key>,
    credit: varint::VarInt,
    mode: Preparation,
    table: &mut Table,
) -> Result<Option<(resident::Key, Slot<'a>)>, stream::Error> {
    let side = match key {
        Some(key) => {
            match sides::State::<true>::new(table).try_exact(resident::Local::new(id, key)) {
                Ok(side) => side,
                Err(_) => return Ok(None),
            }
        }
        None => sides::State::<true>::new(table).claim(id),
    };
    bind::<false>(core, side, id, credit, mode)
}

fn bind<'a, const MISSING_IS_ERROR: bool>(
    core: &'a mut Core,
    side: sides::Entry<'_, true>,
    id: stream::Id,
    credit: varint::VarInt,
    mode: Preparation,
) -> Result<Option<(resident::Key, Slot<'a>)>, stream::Error> {
    let (key, entry) = match side {
        sides::Entry::Occupied(resident) => {
            let entry = core
                .bind_at(resident.slot())
                .ok_or(stream::Error::Capacity)?;
            (resident.key(), entry)
        }
        sides::Entry::Vacant(vacant) => {
            if matches!(mode, Preparation::Live) {
                vacant.release();
                return Ok(None);
            }
            let Some(entry) = core.vacant(slot::Id::new(id)).insert(credit) else {
                vacant.release();
                return Err(stream::Error::Capacity);
            };
            let key = vacant.key();
            vacant.bind(entry.handle());
            (key, entry)
        }
        sides::Entry::Unavailable if !MISSING_IS_ERROR && matches!(mode, Preparation::Live) => {
            return Ok(None);
        }
        sides::Entry::Unavailable => return Err(stream::Error::Capacity),
    };
    Ok(Some((key, entry)))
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
                schedule: schedule::Schedule::default(),
            },
        })
    }

    pub(in crate::conn::stream) fn prepare(
        &mut self,
        id: stream::Id,
        key: Option<resident::Key>,
        relative: streams::Relative,
        params: Option<&param::Set>,
        registry: &mut Table,
    ) -> Result<Option<(resident::Key, Occupied<'_, 'd>)>, stream::Error> {
        let Some((key, entry)) = prepare(
            &mut self.core,
            id,
            key,
            Entry::limit(params, relative),
            Preparation::new(relative),
            registry,
        )?
        else {
            return Ok(None);
        };
        Ok(Some((
            key,
            Occupied {
                entry,
                data: &mut self.data,
            },
        )))
    }

    pub(in crate::conn::stream) fn copy(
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
                let Some((_, entry)) =
                    prepare(core, id, None, credit, Preparation::Create, registry)?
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

    pub(in crate::conn::stream) fn bind(
        &mut self,
        id: stream::Id,
        registry: &Table,
    ) -> Option<(resident::Key, Occupied<'_, 'd>)> {
        let (key, slot) = registry.find::<true>(id)?;
        let entry = self.at(slot)?;
        (entry.id() == id).then_some((key, entry))
    }

    pub(in crate::conn::stream) fn at(&mut self, slot: u32) -> Option<Occupied<'_, 'd>> {
        Some(Occupied {
            entry: self.core.bind_at(slot)?,
            data: &mut self.data,
        })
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

    pub fn charge(&self) -> &Charge {
        &self.data.budget.used
    }

    pub fn resident(&self) -> usize {
        self.charge().resident_bytes + self.cached()
    }

    pub fn cached(&self) -> usize {
        self.data.buffers.resident()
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
    assert!(mem::size_of::<slot::Id<Side>>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<slot::Id<Side>>());
    assert!(mem::size_of::<Handle>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Handle>>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Handle>());
};
const _: () = assert!(
    mem::size_of::<Map<'static>>()
        == mem::size_of::<Pool<Side, queue::Entry, (), plane::RoundRobin<Side>>>()
            + mem::size_of::<Data<'static>>()
);
