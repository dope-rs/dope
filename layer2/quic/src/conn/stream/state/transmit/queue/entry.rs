use crate::conn::machine::storage;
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
    pub(in crate::conn::stream::state::transmit) delivery_group:
        Option<storage::Key<log::GroupTag>>,
    pub(super) reset_stream: owner::Signal<kind::ResetStream>,
}

impl Entry {
    pub(super) fn defer(&mut self, code: errors::Code) {
        self.reset_stream = owner::Signal::pending(code);
        self.reset_error = Some((*code.as_varint()).into());
    }

    pub(super) fn work(
        &self,
        peer: &peer::Peer,
        control: &control::Pending,
        can_control: bool,
    ) -> queue::Work {
        if self.is_deferred() {
            return if !can_control {
                queue::Work::Blocked(0)
            } else if control.storage.available().raw() != 0 {
                queue::Work::Ready
            } else {
                queue::Work::Control(queue::CONTROL)
            };
        }
        if !self.has_pending() || !matches!(self.phase(), Phase::Open | Phase::Marked) {
            return queue::Work::Blocked(0);
        }
        if self.pending.len() == 0 && matches!(self.boundary(0), send::Boundary::End) {
            return queue::Work::Ready;
        }
        let budget = peer.budget(0);
        let credit = self
            .credit
            .limit()
            .get()
            .saturating_sub(self.pending.start().get());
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
        if (budget == 0 && control.storage.can_queue(peer.data_credit.blocked))
            || (credit == 0 && control.storage.can_queue(self.credit.blocked))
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

    pub(super) fn open(&self) -> Result<(), admit::Cause> {
        if self.is_reset() {
            return Err(admit::Cause::Reset);
        }
        match self.finish {
            outbound::Finish::More => Ok(()),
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

    pub(in crate::conn) fn has_pending(&self) -> bool {
        self.pending.len() != 0 || matches!(self.finish, outbound::Finish::Marked)
    }

    pub(in crate::conn) fn boundary(&self, take: usize) -> send::Boundary {
        if take >= self.pending.len() as usize && matches!(self.finish, outbound::Finish::Marked) {
            send::Boundary::End
        } else {
            send::Boundary::More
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
