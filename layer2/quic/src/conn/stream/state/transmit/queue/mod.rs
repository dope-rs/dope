//! Connection-owned stream send queue.

use crate::{conn::stream::state::resident::sides::Claim, stream::Charge};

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
    stream::{cache::BufferCache, send},
    wire::stream::Direction,
};
use control::{kind, owner};
pub(in crate::conn) use credit::Credit;
pub(in crate::conn) use entry::Entry;
pub(in crate::conn) use error::Error;
use o3::depot::{map, queue::pool};
use o3::{
    alloc::Global,
    buffer::{
        segments::scatter::lanes::{self, Member},
        storage::inline,
    },
};
use resident::slot::{self, plane, store};
use send::admit;
use std::{mem, num::NonZero};
use store::Pool;

pub(in crate::conn::stream) mod budget;
mod credit;
mod entry;
mod error;
pub(super) mod schedule;
mod sealed;
pub(in crate::conn) use sealed::Occupied;
pub(in crate::conn) use sealed::handle::Handle;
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

pub(in crate::conn) struct Impact {
    pub(in crate::conn) key: Option<resident::Key>,
    pub(in crate::conn) event: bool,
    pub(in crate::conn) stream: bool,
}

/// Send-map identity domain.
pub(in crate::conn) struct Side;

pub struct Map<'d> {
    core: Core,
    storage: Storage<'d>,
}

use crate::conn::stream::{Core, Slot};

#[repr(C)]
struct Storage<'d> {
    lanes: lanes::Lanes<'d>,
    data: Data,
}

pub(super) fn lane<'a, 'd>(
    lanes: &'a mut lanes::Lanes<'d>,
    index: usize,
) -> lanes::Binding<'a, 'd> {
    let Ok(lane) = lanes.try_bind_mut(index) else {
        unreachable!("lane")
    };
    lane
}

#[repr(C)]
pub(in crate::conn::stream) struct Data {
    pub(super) pending: usize,
    buffers: BufferCache,
    pub(in crate::conn::stream) budget: budget::Budget,
    pub(super) schedule: schedule::Schedule,
}

pub(in crate::conn::stream) fn bind<'a, 'd, T: Target, const CREATE_LOCAL: bool>(
    map: &'a mut Map<'d>,
    side: sides::Entry<'_, true>,
    id: stream::Id,
    relative: streams::Relative,
    params: Option<&param::Set>,
) -> Result<Option<Occupied<'a, 'd>>, stream::Error> {
    let Map { core, storage } = map;
    let entry = match side {
        sides::Entry::Occupied(_, slot) => core.bind_at(slot).ok_or(stream::Error::Capacity)?,
        sides::Entry::Vacant(vacant) => {
            if !CREATE_LOCAL && relative.is_local() {
                vacant.release();
                return Ok(None);
            }
            let credit = Entry::limit(params, relative);
            let Some(entry) = core.vacant(slot::Id::new(id)).insert(credit) else {
                vacant.release();
                return Err(stream::Error::Capacity);
            };
            vacant.bind(entry.handle());
            entry
        }
        sides::Entry::Unavailable if !T::EXACT && !CREATE_LOCAL && relative.is_local() => {
            return Ok(None);
        }
        sides::Entry::Unavailable => return Err(stream::Error::Capacity),
    };
    Ok(Some(Occupied { entry, storage }))
}

impl<'d> Map<'d> {
    pub(in crate::conn) fn try_new(
        limits: &options::Limits,
        capacity: slot::Capacity,
    ) -> Result<Self, queue::Error> {
        let plan = pool::Plan::new(limits.send_parts().get(), capacity.get())
            .map_err(queue::Error::Plan)?;
        let lanes = lanes::Lanes::try_new(plan).map_err(queue::Error::Alloc)?;
        Ok(Self {
            core: Pool::try_new(capacity).map_err(queue::Error::Alloc)?,
            storage: Storage {
                lanes,
                data: Data {
                    pending: 0,
                    buffers: BufferCache::new(),
                    budget: budget::Budget::new(
                        limits.send_bytes(),
                        limits.resident(),
                        limits.send_parts(),
                    ),
                    schedule: schedule::Schedule::default(),
                },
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
        let side = if let Some(key) = key {
            let Ok(row) = registry.exact(resident::Local::new(id, key)) else {
                return Ok(None);
            };
            row.claim(id)
        } else {
            registry.claim(id)
        };
        let Some(key) = side.key() else {
            return if relative.is_local() {
                Ok(None)
            } else {
                Err(stream::Error::Capacity)
            };
        };
        Ok(bind::<stream::Id, false>(self, side, id, relative, params)?.map(|entry| (key, entry)))
    }

    pub(in crate::conn::stream) fn copy(
        &mut self,
        id: stream::Id,
        bytes: &[u8],
        params: Option<&param::Set>,
        relative: streams::Relative,
        registry: &mut Table,
    ) -> Result<(), stream::Error> {
        use o3::mem::credit;

        let mut charge;
        let mut entry = 'admit: {
            let row = registry.entry(id);
            if let Ok(map::Entry::Occupied(found)) = &row
                && let Some(slot) = found.get().slot::<true>()
            {
                let entry = self.core.bind_at(slot);
                if let Some(entry) = &entry {
                    entry.get().open().map_err(stream::Error::Discarded)?;
                } else if relative.is_local() {
                    return Err(stream::Error::Discarded(admit::Cause::Retired));
                }
                charge = Charge::for_copy(bytes);
                self.storage.data.budget.admit(charge)?;
                break 'admit Occupied {
                    entry: entry.ok_or(stream::Error::Capacity)?,
                    storage: &mut self.storage,
                };
            }
            if relative.is_local() {
                return Err(stream::Error::Discarded(admit::Cause::Retired));
            }
            charge = Charge::for_copy(bytes);
            self.storage.data.budget.admit(charge)?;
            bind::<stream::Id, true>(self, row.claim(id), id, relative, params)?
                .ok_or(stream::Error::Discarded(admit::Cause::Retired))?
        };
        let (append, next) = entry
            .try_extend(bytes.len())
            .ok_or(stream::Error::ValueOutOfRange)?;
        let (state, mut chunks, pending, budget, buffers) = entry.parts();
        let Some(vacant) = chunks.vacant() else {
            return Err(stream::Error::Chunks(credit::Error {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
        };
        match inline::Bytes::from_slice(bytes) {
            Ok(buffer) => vacant.append(Member::Inline(buffer)),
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
                    None => match Global.try_vec(bytes.len()) {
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
                buffer.clear();
                buffer.extend_from_slice(bytes);
                vacant.append(Member::Copied(buffer));
            }
        }
        budget.commit(charge, buffers);
        state.append(append, send::Boundary::More);
        *pending = next;
        entry.schedule(append.len() != 0);
        Ok(())
    }

    pub(in crate::conn) fn find(&self, id: stream::Id, registry: &Table) -> Option<&queue::Entry> {
        let (_, slot) = registry.find::<true>(id)?;
        self.core.current(slot)
    }

    pub(in crate::conn::stream) fn bind(
        &mut self,
        slot: u32,
        id: stream::Id,
    ) -> Option<Occupied<'_, 'd>> {
        let entry = self.at(slot)?;
        (entry.id() == id).then_some(entry)
    }

    pub(in crate::conn::stream) fn at(&mut self, slot: u32) -> Option<Occupied<'_, 'd>> {
        Some(Occupied {
            entry: self.core.bind_at(slot)?,
            storage: &mut self.storage,
        })
    }

    pub(super) fn sources(&mut self) -> (&mut Core, &mut lanes::Lanes<'d>) {
        (&mut self.core, &mut self.storage.lanes)
    }

    pub(in crate::conn::stream) fn core(&self) -> &Core {
        &self.core
    }

    pub(in crate::conn::stream) const fn data(&self) -> &Data {
        &self.storage.data
    }

    pub(super) fn data_mut(&mut self) -> &mut Data {
        &mut self.storage.data
    }

    pub(in crate::conn) fn pending(&self) -> usize {
        self.storage.data.pending
    }

    pub(in crate::conn) fn vacancy(&self) -> usize {
        self.core.available()
    }

    pub fn charge(&self) -> &Charge {
        &self.storage.data.budget.used
    }

    pub fn resident(&self) -> usize {
        self.charge().resident_bytes + self.cached()
    }

    pub fn cached(&self) -> usize {
        self.storage.data.buffers.resident()
    }
}

const _: () = {
    assert!(mem::size_of::<Occupied<'static, 'static>>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Occupied<'static, 'static>>>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<slot::Id<Side>>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<slot::Id<Side>>());
    assert!(mem::size_of::<Handle>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Handle>>() == mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Handle>());
};
const _: () = assert!(
    mem::size_of::<Map<'static>>()
        == mem::size_of::<Pool<Side, queue::Entry, (), plane::RoundRobin>>()
            + mem::size_of::<Storage<'static>>()
);
