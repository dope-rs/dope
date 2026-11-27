use crate::stream::{
    outbound,
    send::{self, admit},
};

use crate::conn::output::control::{self, kind};
use crate::conn::stream::resident::slot;
use crate::conn::stream::state::streams;
use crate::conn::stream::state::transmit::{
    log, peer,
    queue::{self, Phase},
};
use crate::errors;
use crate::proto::param;
use crate::wire::stream::Direction;
use crate::wire::varint;
use control::owner;

/// Mutable state for one live stream send queue.
pub(in crate::conn) struct Entry {
    pub(in crate::conn::stream::state::transmit) front: usize,
    pub(in crate::conn::stream::state::transmit) base_offset: varint::VarInt,
    pub(in crate::conn::stream::state::transmit) pending: varint::Span,
    pub(in crate::conn::stream::state::transmit) finish: outbound::Finish,
    pub(in crate::conn::stream::state::transmit) stop_error: Option<varint::Stored>,
    pub(in crate::conn::stream::state::transmit) reset_error: Option<varint::Stored>,
    pub(in crate::conn::stream::state::transmit) cursor: queue::occupied::Cursor,
    pub(super) credit: queue::Credit<kind::StreamBlock>,
    pub(in crate::conn::stream::state::transmit) delivery_group: Option<log::GroupId>,
    pub(super) reset_stream: owner::Signal<kind::ResetStream>,
}

impl Entry {
    pub(super) fn work(
        &self,
        peer: &peer::Peer,
        control: &control::Pending,
        can_control: bool,
    ) -> queue::Work {
        if self.is_deferred() {
            return if !can_control {
                queue::Work::Blocked(0)
            } else if control.available().raw() != 0 {
                queue::Work::Ready
            } else {
                queue::Work::Control(queue::CONTROL)
            };
        }
        let view = self.view();
        if !view.has_pending() || !matches!(self.phase(), Phase::Open | Phase::Marked) {
            return queue::Work::Blocked(0);
        }
        if view.unsent_len() == 0 && matches!(view.boundary(0), send::Boundary::End) {
            return queue::Work::Ready;
        }
        let budget = peer.budget(0);
        let credit = self
            .credit
            .limit()
            .get()
            .saturating_sub(view.next_offset().get());
        if budget != 0 && credit != 0 {
            return queue::Work::Ready;
        }
        let global = if budget == 0 {
            queue::ADVISORY | if credit != 0 { queue::DATA } else { 0 }
        } else {
            0
        };
        if !can_control {
            return queue::Work::Blocked(global);
        }
        let ready = control.ready();
        if (budget == 0 && ready.has_blocked(&peer.data_credit))
            || (credit == 0 && ready.has_blocked(&self.credit))
        {
            queue::Work::Ready
        } else if (budget == 0 && peer.data_credit.blocked.is_none())
            || (credit == 0 && self.credit.blocked.is_none())
        {
            queue::Work::Control(queue::CONTROL | global)
        } else {
            queue::Work::Blocked(global)
        }
    }

    pub(in crate::conn) fn limit(
        peer: Option<&param::Set>,
        stream: streams::Relative,
    ) -> varint::VarInt {
        let Some(peer) = peer else {
            return varint::VarInt::ZERO;
        };
        let flow = peer.flow();
        match (stream.direction(), stream.is_local()) {
            (Direction::Uni, true) => flow.stream_uni(),
            (Direction::Uni, false) => varint::VarInt::ZERO,
            (Direction::Bidi, true) => flow.remote_bidi(),
            (Direction::Bidi, false) => flow.local_bidi(),
        }
    }

    pub(in crate::conn) fn credit(&self) -> &queue::Credit<kind::StreamBlock> {
        &self.credit
    }

    pub(in crate::conn) fn is_deferred(&self) -> bool {
        self.reset_stream.is_deferred()
    }

    pub(super) fn deferred(
        &mut self,
    ) -> Option<(owner::Deferred<'_, kind::ResetStream>, varint::VarInt)> {
        Some((self.reset_stream.deferred()?, self.pending.start()))
    }

    pub(in crate::conn) fn is_reset(&self) -> bool {
        !self.reset_stream.is_empty()
    }

    pub(in crate::conn) fn phase(&self) -> Phase {
        if self.is_reset() {
            return Phase::Reset;
        }
        match self.finish {
            outbound::Finish::More => Phase::Open,
            outbound::Finish::Marked => Phase::Marked,
            outbound::Finish::Sent => Phase::Sent,
            outbound::Finish::Acked => Phase::Acked,
        }
    }

    pub(super) fn open(&mut self) -> Result<Open<'_>, admit::Cause> {
        if self.is_reset() {
            return Err(admit::Cause::Reset);
        }
        match self.finish {
            outbound::Finish::More => Ok(Open(self)),
            outbound::Finish::Marked | outbound::Finish::Sent | outbound::Finish::Acked => {
                Err(admit::Cause::Finished)
            }
        }
    }

    pub(in crate::conn) fn head_offset(&self) -> u64 {
        self.base_offset.get() - self.front as u64
    }

    pub(in crate::conn) fn buffered_len(&self) -> usize {
        (self.pending.end().get() - self.base_offset.get()) as usize
    }

    pub(in crate::conn) fn view(&self) -> outbound::View {
        outbound::View {
            pending: self.pending,
            finish: self.finish,
        }
    }

    pub(in crate::conn) fn stop_error(&self) -> Option<errors::Code> {
        self.stop_error
            .map(|value| errors::Code::from_varint(value.get()))
    }

    pub(in crate::conn) fn reset_error(&self) -> Option<errors::Code> {
        self.reset_error
            .map(|value| errors::Code::from_varint(value.get()))
    }

    pub(super) fn append(&mut self, pending: varint::Span, boundary: send::Boundary) {
        self.pending = pending;
        if matches!(boundary, send::Boundary::End) {
            self.finish = outbound::Finish::Marked;
        }
    }
}

pub(super) struct Open<'a>(&'a mut Entry);

pub(super) struct Append<'a> {
    open: Open<'a>,
    pending: varint::Span,
}

impl<'a> Open<'a> {
    pub(super) fn plan_append(self, bytes: usize) -> Option<Append<'a>> {
        let pending = self.0.pending.try_extend(bytes as u64)?;
        Some(Append {
            open: self,
            pending,
        })
    }

    pub(super) fn mark_fin(self) {
        self.0.finish = outbound::Finish::Marked;
    }
}

impl<'a> Append<'a> {
    pub(super) fn into_parts(self) -> (&'a mut Entry, varint::Span) {
        (self.open.0, self.pending)
    }

    pub(super) fn commit(self, boundary: send::Boundary) {
        self.open.0.append(self.pending, boundary);
    }
}

impl slot::Reusable for Entry {
    type Init = varint::VarInt;

    fn new(init: Self::Init) -> Self {
        Self {
            front: 0,
            base_offset: varint::VarInt::ZERO,
            pending: varint::Span::ZERO,
            finish: outbound::Finish::More,
            stop_error: None,
            reset_error: None,
            cursor: queue::occupied::Cursor::default(),
            credit: queue::Credit::new(init),
            delivery_group: None,
            reset_stream: owner::Signal::new(),
        }
    }

    fn reuse(&mut self, init: Self::Init) {
        self.credit = queue::Credit::new(init);
    }
}

const _: () = assert!(std::mem::size_of::<Entry>() == 15 * std::mem::size_of::<u64>());
const _: () = assert!(std::mem::size_of::<Open<'_>>() == std::mem::size_of::<usize>());
const _: () = assert!(std::mem::size_of::<Append<'_>>() == 3 * std::mem::size_of::<usize>());
