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
use crate::wire::ranges::plan::{self, Plan};
use crate::wire::{frame, stream, varint};
use control::journal;
use o3::depot;
use std::num::NonZero;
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
        shadow: &'a mut plan::Shadow,
    ) -> Result<Plan<'a>, detail::Ranges> {
        Read::new(&self.entry.value().buffer, self.arena).try_plan(shadow)
    }

    pub(in crate::conn) fn has_event(&self) -> bool {
        self.entry.auxiliary().is_some()
    }
}

pub(in crate::conn) enum Slot<'map, B: Recv> {
    Occupied(Occupied<'map, B>),
    Vacant,
    Unavailable,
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
        let position = self.entry.position_mut();
        let Some((hold, event)) = events::State::<false>::new(registry).hold_id(id) else {
            return;
        };
        if matches!(
            events.push_read(hold, event.key(), position, id),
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
        let position = self.entry.position_mut();
        let Some((hold, event)) = events::State::<false>::new(registry).hold_id(id) else {
            return;
        };
        if matches!(
            events.push_reset(hold, event.key(), position, id, code),
            queue::Push::Rollback
        ) {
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
        let limit = NonZero::new(free).and_then(|free| stream.credit.release(base, free));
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
                Ok(reclaim) => {
                    reclaim.remove::<true>(table, ctrl, (!reset).then_some(events));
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
    /// Only an epoch with no outstanding receive credit can be recycled.
    pub(in crate::conn) fn remove<const CANCEL: bool>(
        self,
        registry: &mut Table,
        ctrl: &mut control::State,
        events: Option<&mut queue::Pending>,
    ) {
        let Occupied { mut entry, arena } = self.slot;
        let id = entry.id();
        let Some(row) = registry.row(id) else {
            return;
        };
        let cancel = if CANCEL && let Some(events) = events {
            let position = entry.position_mut();
            let pending = position.is_some();
            if pending {
                events.cancel_read(resident::Key(row.key()), position, id);
            }
            pending
        } else {
            false
        };
        if matches!(
            sides::release_recv::<CANCEL>(row, entry.handle().index(), cancel),
            sides::RecvRelease::Detached
        ) {
            entry.retire(recycle::Recycle::new(ctrl, arena));
        }
    }
}
