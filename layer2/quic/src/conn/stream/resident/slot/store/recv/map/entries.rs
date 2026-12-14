use crate::conn::output::control;
use crate::conn::output::delivery;
use crate::conn::stream::event::queue;
use crate::conn::stream::resident::slot::store::recv::map::{
    Handle, Held, Lane, Node, Row, recycle, views,
};
use crate::conn::stream::resident::slot::store::recv::{self, state};
use crate::conn::stream::resident::{self, slot::store};
use crate::conn::stream::state::receive::credits::Flow;
use crate::conn::stream::state::resident::{sides, table::Table};
use crate::errors::{Code, detail};
use crate::stream::Recv;
use crate::wire::ranges::plan::{self, Plan};
use crate::wire::{frame, stream, varint};
use o3::depot::queue::indexed::keyed;
use std::{num::NonZero, ops::ControlFlow};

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
    pub(in crate::conn::stream) entry: store::Occupied<'map, recv::Entry<B>>,
}

impl<'map, B: Recv> Occupied<'map, B> {
    fn row(&mut self) -> &mut Row<B> {
        self.entry.owner.row_mut(self.entry.node)
    }

    pub(in crate::conn::stream) fn state(&self) -> &recv::State {
        &self.entry.get().state
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.entry.id()
    }

    pub(in crate::conn) fn borrow(&mut self) -> views::Write<'_, B> {
        let index = self.entry.index();
        let Some(row) = self.entry.owner.nodes.write(index) else {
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
            self.finish::<false>(varint::VarInt::ZERO, 0, control, registry, events)
                .break_value()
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
        self.entry
            .get_mut()
            .state
            .replace(ctrl, state::Signal::Limit(None));
        self.borrow().clear();
        self.entry.set_active(false);
    }

    pub(in crate::conn) fn finish<const EOF: bool>(
        mut self,
        base: varint::VarInt,
        free: u64,
        ctrl: &mut control::State,
        table: &mut Table,
        events: &mut queue::Pending,
    ) -> ControlFlow<stream::Id, bool> {
        let id = self.id();
        let handle = Handle::from_storage(self.entry.handle());
        let stream = &mut self.entry.get_mut().state;
        let grow =
            NonZero::new(free).is_some_and(|free| stream.credit.release(base, free).is_continue());
        let reset = stream.is_reset();
        let eof = (!reset || EOF) && stream.is_eof();
        if reset || eof {
            if let Ok(reclaim) = self.try_reclaim() {
                reclaim.remove(table, ctrl, (!reset).then_some(events));
                return ControlFlow::Break(id);
            }
        } else if grow
            && let state::Signal::Limit(owner) = &mut stream.signal
            && (owner.is_none()
                || ctrl
                    .storage
                    .revise(
                        owner,
                        delivery::Control::MaxStreamData(id, handle, stream.credit.desired(base)),
                    )
                    .is_err())
        {
            self.entry.set_active(true);
        }
        ControlFlow::Continue(eof)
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
        state.replace(ctrl, state::Signal::Stop(code));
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
