use crate::conn::output::control;
use crate::conn::output::delivery;
use crate::conn::stream::event::queue::{self, readable};
use crate::conn::stream::resident::slot::store::recv;
use crate::conn::stream::resident::slot::store::recv::map::{
    self, Handle, Held, Node, Side, Tag, recycle, views,
};
use crate::conn::stream::resident::{
    self,
    slot::{self, plane, store},
};
use crate::conn::stream::state::resident::{events, sides, table::Table};
use crate::errors::detail;
use crate::stream::Recv;
use crate::wire::ranges::{inserts, plan};
use crate::wire::{frame, stream, varint};
use control::journal;
use o3::depot;
use std::ops;
use views::Read;

pub(in crate::conn) struct Resolved<'map, B: Recv> {
    pub(super) entry: slot::Resolved<'map, Side, recv::Entry<B>, Option<readable::Handle>>,
    pub(super) arena: &'map depot::raw::Arena<Node<B>, Tag>,
}

impl<B: Recv> Resolved<'_, B> {
    pub(in crate::conn) fn state(&self) -> &recv::State {
        &self.entry.value().state
    }

    pub(in crate::conn) fn try_plan<'a>(
        &self,
        segs: &'a mut Vec<ops::Range<u64>>,
        parts: &'a mut Vec<inserts::Part>,
    ) -> Result<plan::Plan<'a>, detail::Ranges> {
        Read::new(&self.entry.value().buffer, self.arena).try_plan(segs, parts)
    }

    pub(in crate::conn) fn has_event(&self) -> bool {
        self.entry.auxiliary().is_some()
    }
}

pub(in crate::conn) enum Slot<'map, B: Recv> {
    Occupied(Occupied<'map, B>),
    Vacant(Vacant<'map, B>),
    Unavailable,
}

impl<'map, B: Recv> Slot<'map, B> {
    pub(in crate::conn) fn insert(self, registry: &mut Table) -> Option<Occupied<'map, B>> {
        match self {
            Self::Occupied(occupied) => {
                let slot = occupied.entry.handle().index();
                match sides::State::<false>::new(registry).claim(occupied.id()) {
                    sides::Entry::Occupied(resident) if resident.slot() == slot => Some(occupied),
                    sides::Entry::Occupied(_) | sides::Entry::Unavailable => None,
                    sides::Entry::Vacant(vacant) => {
                        vacant.release();
                        None
                    }
                }
            }
            Self::Vacant(vacant) => {
                let id = vacant.entry.id();
                let sides::Entry::Vacant(resident) = sides::State::<false>::new(registry).claim(id)
                else {
                    return None;
                };
                let Some(occupied) = vacant.insert() else {
                    resident.release();
                    return None;
                };
                resident.bind(occupied.entry.handle());
                Some(occupied)
            }
            Self::Unavailable => None,
        }
    }
}

pub(in crate::conn) struct Occupied<'map, B: Recv> {
    pub(in crate::conn::stream) entry:
        store::Occupied<'map, Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
    pub(in crate::conn::stream) arena: &'map depot::raw::Arena<Node<B>, Tag>,
}

impl<'map, B: Recv> Occupied<'map, B> {
    pub(in crate::conn::stream) fn state(&self) -> &recv::State {
        &self.entry.get().state
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.entry.id()
    }

    fn key(&self, registry: &Table) -> Option<resident::Key> {
        registry.key(self.entry.id())
    }

    pub(in crate::conn) fn borrow(&mut self) -> views::Write<'map, '_, B> {
        views::Write {
            entry: self.entry.get_mut(),
            arena: self.arena,
        }
    }

    pub(in crate::conn) fn hold(
        mut self,
        control: &mut control::State,
        registry: &mut Table,
        events: &mut queue::Pending,
    ) -> ((Option<Held<B>>, bool), Option<stream::Id>) {
        let held = self.borrow().read_buffer().map(|(buffer, bytes)| Held {
            buffer,
            handle: Handle::from_storage(self.entry.handle()),
            bytes,
        });
        let eof = self.entry.get().state.is_eof();
        let retired = if held.is_none() && eof {
            self.finish(varint::VarInt::ZERO, 0, control, registry, events)
        } else {
            None
        };
        ((held, eof), retired)
    }

    pub(in crate::conn) fn observe(
        &mut self,
        offset: varint::VarInt,
        record: plan::Record,
        boundary: frame::Boundary,
    ) {
        self.entry.get_mut().state.observe(offset, record, boundary);
    }

    pub(in crate::conn) fn reset(&mut self, end: u64) {
        self.entry.get_mut().state.reset(end);
    }

    pub(in crate::conn) fn stop(&mut self, ctrl: &mut control::State, code: crate::errors::Code) {
        let state = &mut self.entry.get_mut().state;
        if state.is_reset() {
            return;
        }
        ctrl.storage.remove(&mut state.max_stream_data);
        state.clear_credit();
        state.stop_sending.defer(ctrl, code);
        self.activate();
    }

    pub(in crate::conn) fn push_read(
        &mut self,
        events: &mut queue::Permit<'_>,
        registry: &mut Table,
    ) {
        let id = self.entry.id();
        let Some(key) = self.key(registry) else {
            return;
        };
        let position = self.entry.position_mut();
        let Some((hold, event)) = events::State::<false>::new(registry).hold(key, id) else {
            return;
        };
        if matches!(
            events.push_read(hold, key, position, id),
            queue::Push::Rollback
        ) {
            event.release();
        }
    }

    pub(in crate::conn) fn push_reset(
        &mut self,
        events: &mut queue::Permit<'_>,
        registry: &mut Table,
        code: crate::errors::Code,
    ) {
        let id = self.entry.id();
        let Some(key) = self.key(registry) else {
            return;
        };
        let position = self.entry.position_mut();
        let Some((hold, event)) = events::State::<false>::new(registry).hold(key, id) else {
            return;
        };
        if matches!(
            events.push_reset(hold, key, position, id, code),
            queue::Push::Rollback
        ) {
            event.release();
        }
    }

    pub(in crate::conn) fn cancel_read(
        &mut self,
        events: &mut queue::Pending,
        registry: &mut Table,
    ) {
        let id = self.entry.id();
        let Some(key) = self.key(registry) else {
            return;
        };
        let position = self.entry.position_mut();
        let pending = position.is_some();
        events.cancel_read(key, position, id);
        if pending && let Some(event) = events::State::<false>::new(registry).held(key, id) {
            event.release();
        }
    }

    pub(in crate::conn) fn activate(&mut self) {
        self.entry.set_active(true);
    }

    /// Retains the exact occupied epoch while admitting its retirement.
    pub(in crate::conn) fn try_reclaim(mut self) -> Result<Reclaim<'map, B>, Self> {
        let stream = &self.entry.get_mut().state;
        if stream.credit.has_held(stream.delivered_to()) {
            Err(self)
        } else {
            Ok(Reclaim { slot: self })
        }
    }

    /// Keeps the generation occupied while removing it from control topology.
    /// Outstanding receive capabilities use this terminal tombstone until the
    /// final capability returns its credit.
    pub(in crate::conn) fn retain(mut self, ctrl: &mut control::State) {
        self.entry.get_mut().state.retire(ctrl);
        map::raw::clear(&mut self.borrow());
        self.entry.set_active(false);
    }

    pub(in crate::conn) fn finish(
        mut self,
        base: varint::VarInt,
        free: u64,
        ctrl: &mut control::State,
        table: &mut Table,
        events: &mut queue::Pending,
    ) -> Option<stream::Id> {
        let id = self.id();
        let handle = Handle::from_storage(self.entry.handle());
        let stream = &mut self.entry.get_mut().state;
        let limit = if free == 0 {
            None
        } else {
            stream.credit.release(base, free)
        };
        let reset = stream.is_reset();
        let done = reset || stream.is_eof();
        let credit = match limit {
            None => false,
            Some(_) if done || !stream.stop_sending.is_empty() => false,
            Some(limit) => match ctrl.storage.revise(
                &mut stream.max_stream_data,
                delivery::Control::MaxStreamData(id, handle, limit),
            ) {
                Ok(()) => false,
                Err(journal::Error::Vacant | journal::Error::Revision(_)) => {
                    stream.mark_credit();
                    true
                }
            },
        };
        if done {
            match self.try_reclaim() {
                Ok(mut reclaim) => {
                    if !reset {
                        reclaim.cancel_read(events, table);
                    }
                    reclaim.remove(table, ctrl);
                    Some(id)
                }
                Err(_) => None,
            }
        } else {
            if credit {
                self.activate();
            }
            None
        }
    }
}

pub(in crate::conn) struct Reclaim<'map, B: Recv> {
    slot: Occupied<'map, B>,
}

impl<B: Recv> Reclaim<'_, B> {
    pub(in crate::conn) fn cancel_read(
        &mut self,
        events: &mut queue::Pending,
        registry: &mut Table,
    ) {
        self.slot.cancel_read(events, registry);
    }

    /// Only an epoch with no outstanding receive credit can be recycled.
    pub(in crate::conn) fn remove(self, registry: &mut Table, ctrl: &mut control::State) {
        let Occupied { entry, arena } = self.slot;
        let id = entry.id();
        let Some(key) = registry.key(id) else {
            return;
        };
        let slot = entry.handle().index();
        if sides::State::<false>::new(registry)
            .remove(key, id, slot)
            .is_none()
        {
            return;
        }
        entry.retire(recycle::Recycle::new(ctrl, arena));
    }
}

pub(in crate::conn) struct Vacant<'map, B: Recv> {
    pub(super) entry:
        store::Vacant<'map, Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
    pub(super) arena: &'map depot::raw::Arena<Node<B>, Tag>,
}

impl<'map, B: Recv> Vacant<'map, B> {
    pub(in crate::conn) fn insert(self) -> Option<Occupied<'map, B>> {
        self.entry.insert(()).map(|entry| Occupied {
            entry,
            arena: self.arena,
        })
    }
}
