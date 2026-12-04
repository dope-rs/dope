use crate::stream::send::{self, admit};
use o3::depot::arena::slab::key;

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

/// Mutable state for one live stream send queue.
pub(in crate::conn) struct Entry {
    pub(in crate::conn::stream) front: usize,
    pub(in crate::conn::stream) base_offset: varint::VarInt,
    pub(in crate::conn::stream) pending: varint::Span,
    pub(in crate::conn::stream) phase: Phase,
    pub(in crate::conn::stream) stop_error: Option<varint::Stored>,
    pub(in crate::conn::stream) cursor: queue::Cursor,
    pub(super) credit: queue::Credit<kind::StreamBlock>,
    pub(in crate::conn::stream) delivery_group: Option<key::Handle<log::GroupTag>>,
}

impl Entry {
    pub(super) fn work(
        &self,
        peer: &peer::Peer,
        control: &control::State,
        permit: bool,
    ) -> queue::Work {
        if self.is_deferred() {
            return if !permit {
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
        if !permit {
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
        matches!(self.phase, Phase::Deferred(_))
    }

    pub(super) fn deferred(&mut self) -> Option<(&mut Phase, errors::Code, varint::VarInt)> {
        let Phase::Deferred(code) = &self.phase else {
            return None;
        };
        let code = *code;
        Some((&mut self.phase, code, self.pending.start()))
    }

    pub(in crate::conn) fn is_reset(&self) -> bool {
        matches!(self.phase, Phase::Deferred(_) | Phase::Reset { .. })
    }

    pub(in crate::conn) fn phase(&self) -> &Phase {
        &self.phase
    }

    pub(in crate::conn::stream) fn open(&self) -> Result<(), admit::Cause> {
        match self.phase {
            Phase::Open => Ok(()),
            Phase::Deferred(_) | Phase::Reset { .. } => Err(admit::Cause::Reset),
            Phase::Marked | Phase::Sent | Phase::Acked => Err(admit::Cause::Finished),
        }
    }

    pub(in crate::conn) fn head_offset(&self) -> u64 {
        self.base_offset.get() - self.front as u64
    }

    pub(in crate::conn) fn buffered_len(&self) -> usize {
        (self.pending.end().get() - self.base_offset.get()) as usize
    }

    pub(in crate::conn) fn has_pending(&self) -> bool {
        self.pending.len() != 0 || matches!(self.phase, Phase::Marked)
    }

    pub(in crate::conn) fn boundary(&self, take: usize) -> send::Boundary {
        if take >= self.pending.len() as usize && matches!(self.phase, Phase::Marked) {
            send::Boundary::End
        } else {
            send::Boundary::More
        }
    }

    pub(in crate::conn) fn stop_error(&self) -> Option<errors::Code> {
        self.stop_error
            .map(|value| errors::Code::from_varint(value.get()))
    }

    pub(in crate::conn::stream) fn append(
        &mut self,
        pending: varint::Span,
        boundary: send::Boundary,
    ) {
        self.pending = pending;
        if matches!(boundary, send::Boundary::End) {
            self.phase = Phase::Marked;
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
            phase: Phase::Open,
            stop_error: None,
            cursor: queue::Cursor::default(),
            credit: queue::Credit::new(init),
            delivery_group: None,
        }
    }

    fn reuse(&mut self, init: Self::Init) {
        self.credit = queue::Credit::new(init);
    }
}

const _: () = assert!(std::mem::size_of::<Entry>() == 15 * std::mem::size_of::<u64>());
