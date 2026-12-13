use crate::conn::output::control;
use crate::conn::output::delivery;
use crate::conn::stream::event::queue::{self, readable};
use crate::conn::stream::resident::slot::store::recv::map::{
    Handle, Held, Lane, Node, Row, Side, recycle, views,
};
use crate::conn::stream::resident::slot::store::recv::{self, state};
use crate::conn::stream::resident::{
    self,
    slot::{plane, store},
};
use crate::conn::stream::state::receive::credits::Flow;
use crate::conn::stream::state::resident::{sides, table::Table};
use crate::errors::{Code, detail};
use crate::stream::Recv;
use crate::wire::ranges::plan::{self, Plan};
use crate::wire::{frame, stream, varint};
use control::journal;
use o3::depot::queue::indexed::keyed;
use std::num::NonZero;

pub(in crate::conn) struct Resolved<'map, B: Recv> {
    pub(super) entry: keyed::View<'map, Row<B>, Node<B>, Lane<B>>,
}

impl<B: Recv> Resolved<'_, B> {
    pub(in crate::conn) fn state(&self) -> &recv::State {
        &self.entry.get().value.state
    }

    pub(in crate::conn) fn try_plan<'a>(
        &self,
        shadow: Plan<'a>,
    ) -> Result<Plan<'a>, detail::Ranges> {
        shadow.try_seed(
            self.entry.get().value.buffer.next,
            self.entry.gaps().map(|part| part.start..part.end()),
        )
    }

    pub(in crate::conn) fn has_event(&self) -> bool {
        self.entry.get().auxiliary.is_some()
    }
}

pub(in crate::conn) enum Slot<'map, B: Recv> {
    Occupied(Attached<'map, B>),
    Vacant,
    Unavailable,
}

pub(in crate::conn) struct Occupied<'map, B: Recv> {
    pub(in crate::conn::stream) entry:
        store::Occupied<'map, Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
}

impl<'map, B: Recv> Occupied<'map, B> {
    fn row(&mut self) -> &mut Row<B> {
        self.entry.owner.storage.row_mut(self.entry.node)
    }

    pub(in crate::conn::stream) fn state(&self) -> &recv::State {
        &self.entry.get().state
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.entry.id()
    }

    pub(in crate::conn) fn borrow(&mut self) -> views::Write<'_, B> {
        let index = self.entry.index();
        let Some(row) = self.entry.owner.storage.nodes.write(index) else {
            unreachable!("row")
        };
        views::Write { row }
    }

    pub(in crate::conn) fn hold(
        mut self,
        control: &mut control::State,
        registry: &mut Table,
        events: &mut queue::Pending,
    ) -> ((Option<Held<B>>, bool), Option<stream::Id>) {
        let held = state::read_buffer(self.borrow()).map(|(buffer, bytes)| Held {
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

    /// Retains the exact occupied epoch while admitting its retirement.
    pub(in crate::conn) fn try_reclaim(self) -> Result<Reclaim<'map, B>, Self> {
        if has_held(self.state()) {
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
        self.borrow().clear();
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
                    reclaim.remove(table, ctrl, (!reset).then_some(events));
                    Some(id)
                }
                Err(_) => None,
            }
        } else {
            if credit {
                self.entry.set_active(true);
            }
            None
        }
    }
}

pub(in crate::conn) struct Attached<'a, B: Recv> {
    pub(super) slot: Occupied<'a, B>,
    pub(super) side: sides::Side<'a, false, false>,
}

impl<B: Recv> Attached<'_, B> {
    pub(in crate::conn) fn observe(
        &mut self,
        offset: varint::VarInt,
        record: plan::Record,
        boundary: frame::Boundary,
        window: &mut Flow,
        events: &mut queue::Permit<'_>,
    ) {
        let row = self.slot.row();
        let state = &mut row.value.state;
        let prior = state.high();
        state.observe(offset, record, boundary);
        window.advance(state.high() - prior);
        if record.len() != 0 || matches!(boundary, frame::Boundary::End) {
            Self::push(row, &mut self.side, events, None);
        }
    }

    pub(in crate::conn) fn reset(
        mut self,
        end: u64,
        code: Code,
        window: &mut Flow,
        events: &mut queue::Permit<'_>,
        ctrl: &mut control::State,
    ) -> Option<stream::Id> {
        let row = self.slot.row();
        let state = &mut row.value.state;
        let prior = state.high();
        state.reset(end);
        window.advance(end - prior);
        let id = row.id;
        Self::push(row, &mut self.side, events, Some(code));
        if has_held(&row.value.state) {
            self.slot.retain(ctrl);
            None
        } else {
            self.side.release();
            Reclaim { slot: self.slot }.retire(ctrl);
            Some(id)
        }
    }

    pub(in crate::conn) fn stop(mut self, ctrl: &mut control::State, code: Code) {
        let state = &mut self.slot.entry.get_mut().state;
        if state.is_reset() {
            return;
        }
        ctrl.storage.remove(&mut state.max_stream_data);
        state.clear_credit();
        state.stop_sending.defer(ctrl, code);
        self.slot.entry.set_active(true);
    }

    fn push(
        row: &mut Row<B>,
        side: &mut sides::Side<'_, false, false>,
        events: &mut queue::Permit<'_>,
        reset: Option<Code>,
    ) {
        let (hold, key) = side.hold();
        let result = match reset {
            Some(code) => events.push_reset(hold, key, &mut row.auxiliary, row.id, code),
            None => events.push_read(hold, key, &mut row.auxiliary, row.id),
        };
        if matches!(result, queue::Push::Rollback) {
            side.refund();
        }
    }
}

fn has_held(state: &recv::State) -> bool {
    state.credit.has_held(state.delivered_to())
}

pub(in crate::conn) struct Reclaim<'map, B: Recv> {
    slot: Occupied<'map, B>,
}

impl<B: Recv> Reclaim<'_, B> {
    /// Only an epoch with no outstanding receive credit can be recycled.
    pub(in crate::conn) fn remove(
        mut self,
        registry: &mut Table,
        ctrl: &mut control::State,
        events: Option<&mut queue::Pending>,
    ) {
        let index = self.slot.entry.node;
        let node = self.slot.row();
        let id = node.id;
        let Some(row) = registry.row(id) else {
            return;
        };
        let cancel = if let Some(events) = events
            && node.auxiliary.is_some()
        {
            events.cancel_read(resident::Key(row.key()), &mut node.auxiliary, id);
            true
        } else {
            false
        };
        if matches!(
            sides::release_recv(row, index.raw(), cancel),
            sides::RecvRelease::Detached
        ) {
            self.retire(ctrl);
        }
    }

    fn retire(mut self, ctrl: &mut control::State) {
        self.slot.borrow().clear();
        self.slot.entry.retire(recycle::Recycle::new(ctrl));
    }
}
