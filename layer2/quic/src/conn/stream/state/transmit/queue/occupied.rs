use o3::depot::arena::slab::key;
use o3::{
    base::num::bounded,
    buffer::segments::scatter,
    depot::{arena::linked, queue::pool},
};

use crate::wire::varint;
use crate::{
    conn, errors,
    stream::{outbound, release, send},
};
use conn::stream::event::queue::Pending;
use conn::stream::{self, resident};
use conn::{
    output::control,
    stream::state::transmit::{log, queue},
};
use control::{encode::Transaction, kind::StreamBlock};
use log::journal;

use queue::{Data, Handle, Phase, Side, budget};
use release::{Batch, Observer};
use resident::slot::{plane, store};
use send::admit;
use std::num::NonZero;

#[derive(Default)]
pub(in crate::conn::stream) struct Cursor {
    pub(in crate::conn::stream) index: Option<linked::raw::Index>,
    pub(in crate::conn::stream) start: u64,
    pub(in crate::conn::stream) segments: scatter::raw::Position,
}

impl Cursor {
    pub(in crate::conn::stream) fn clear(&mut self) {
        self.index = None;
    }
}

impl<'d, P> Occupied<'_, 'd, P> {
    pub(in crate::conn::stream) fn mark_fin(&mut self) {
        if self.entry.get().open().is_ok() {
            self.entry.get_mut().phase = Phase::Marked;
            self.refresh(true);
        }
    }

    /// The packet issuer retains limit in the original output and excludes
    /// the maximum STREAM header from take before selecting this source.
    pub(in crate::conn) unsafe fn write<W: Transaction>(
        &mut self,
        take: usize,
        out: &mut W,
        limit: usize,
    ) -> Result<Option<outbound::Written>, W::ExactError> {
        use conn::stream::state::transmit::Prepared;

        let id = self.id();
        let (_, entry, chunks, _, _, _) = self.split();
        let (prefix, pending) = entry.pending.split_prefix(take as u64);
        let range = outbound::Range::new(prefix, entry.boundary(prefix.len() as usize));
        let before = out.as_ref().len();
        if range.len() == 0 {
            let offset = varint::VarInt::from_bounded(bounded::U64::mask(range.offset()));
            let header = 2
                + usize::from(id.varint().encoded_len())
                + if offset == varint::VarInt::ZERO {
                    0
                } else {
                    usize::from(offset.encoded_len())
                };
            if header > limit.saturating_sub(before) {
                return Ok(None);
            }
        }
        let source = Prepared {
            cursor: &mut entry.cursor,
            chunks: chunks.into(),
            range,
            start: entry.base_offset.get() - entry.front as u64,
        };
        // SAFETY: nonempty take was limited by the original packet's remaining
        // room minus the maximum STREAM header; FIN-only was admitted above.
        unsafe { source.write(id, out)? };
        let wire_len = NonZero::<u16>::MIN.saturating_add((out.as_ref().len() - before - 1) as u16);
        Ok(Some(outbound::Written {
            pending,
            wire_len,
            bytes: range.len_usize() as u16,
            boundary: range.boundary(),
        }))
    }

    fn discard<M: release::Mode>(&mut self, log: &mut journal::Journal) -> Batch<M> {
        let (_, entry, mut chunks, pending, _, buffers) = self.split();
        let unsent = entry.pending.len() as usize;
        if let Some(group) = entry.delivery_group.take() {
            log.cancel(group);
        }
        entry.cursor.clear();
        let mut released = Batch::wire_bytes(entry.buffered_len());
        while let Some(front) = chunks.front_mut() {
            released.release(front, buffers);
        }
        entry.base_offset = entry.pending.start();
        entry.pending = varint::Span::empty(entry.base_offset);
        entry.front = 0;
        *pending -= unsent;
        released
    }

    fn release<I: Copy, E: release::Sink<I>, const TRACKED: usize>(
        &mut self,
        released: Batch<E::Mode>,
        cause: release::Cause,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
        identity: I,
    ) {
        self.data.budget.release(released.budget, events, effects);
        if let Some(observer) = evidence.receipts() {
            observer.release(
                identity,
                released.proof,
                admit::Source::new(self.id()),
                cause,
            );
        }
    }

    pub(in crate::conn::stream) fn stop_reset<
        I: Copy,
        E: release::Sink<I>,
        const TRACKED: usize,
    >(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::State,
        code: errors::Code,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
        identity: I,
    ) {
        self.entry.get_mut().stop_error = Some((*code.as_varint()).into());
        let released = self.discard::<E::Mode>(log);
        let reset = !self.entry.get().is_reset();
        if reset {
            self.entry.get_mut().phase = Phase::Deferred(code);
        }
        control
            .storage
            .remove(&mut self.entry.get_mut().credit.blocked);
        self.release(
            released,
            release::Cause::Stopped,
            events,
            effects,
            evidence,
            identity,
        );
        if reset {
            if let Some(observer) = evidence.receipts() {
                observer.release(
                    identity,
                    Default::default(),
                    admit::Source::new(self.id()),
                    release::Cause::Reset,
                );
            }
            self.refresh(true);
        }
    }

    pub(in crate::conn) fn reset<I: Copy, E: release::Sink<I>, const TRACKED: usize>(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::State,
        code: errors::Code,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
        identity: I,
    ) {
        if self.entry.get().is_reset() {
            return;
        }
        self.entry.get_mut().phase = Phase::Deferred(code);
        let released = self.discard::<E::Mode>(log);
        control
            .storage
            .remove(&mut self.entry.get_mut().credit.blocked);
        self.release(
            released,
            release::Cause::Reset,
            events,
            effects,
            evidence,
            identity,
        );
        self.refresh(true);
    }

    pub(in crate::conn::stream) fn close<I: Copy, E: release::Sink<I>, const TRACKED: usize>(
        &mut self,
        log: &mut journal::Journal,
        cause: release::Cause,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
        identity: I,
    ) {
        self.entry.get_mut().stop_error = Some((*errors::Code::ZERO.as_varint()).into());
        let released = self.discard::<E::Mode>(log);
        self.release(released, cause, events, effects, evidence, identity);
    }

    pub(in crate::conn::stream) fn reject_early(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::State,
    ) -> Result<(), conn::Error> {
        use crate::wire::varint;
        let (_, entry, _, pending, _, _) = self.split();
        let reset = match entry.phase() {
            Phase::Deferred(code) => Some(*code),
            Phase::Reset { code, owner } => {
                control.storage.remove(&mut Some(*owner));
                Some(*code)
            }
            _ => None,
        };
        if let Some(code) = reset {
            entry.phase = Phase::Deferred(code);
            entry.front = 0;
            entry.base_offset = varint::VarInt::ZERO;
            entry.pending = varint::Span::ZERO;
        } else {
            if entry.base_offset != varint::VarInt::ZERO || matches!(entry.phase(), Phase::Acked) {
                return Err(conn::Error::ProtocolViolation);
            }
            let bytes = entry.buffered_len() - entry.pending.len() as usize;
            let next = *pending + bytes;
            if let Some(group) = entry.delivery_group.take() {
                log.cancel(group);
            }
            entry.pending = varint::Span::from_zero(entry.pending.end());
            if matches!(entry.phase(), Phase::Sent) {
                entry.phase = Phase::Marked;
            }
            *pending = next;
        }
        Ok(())
    }
}

impl<'d> Occupied<'_, 'd, journal::Insert> {
    pub(in crate::conn::stream) fn group(
        &mut self,
    ) -> (Handle, &mut Option<key::Handle<log::GroupTag>>) {
        (
            Handle::from_storage(self.entry.handle()),
            &mut self.entry.get_mut().delivery_group,
        )
    }

    pub(in crate::conn::stream) fn publish(mut self, written: outbound::Written) {
        let entry = self.entry.get_mut();
        entry.pending = written.pending;
        if matches!(written.boundary, send::Boundary::End) {
            entry.phase = Phase::Sent;
        }
        self.refresh(false);
    }
}

pub(in crate::conn) struct Occupied<'map, 'd, P = ()> {
    pub(in crate::conn) entry:
        store::Occupied<'map, Side, queue::Entry, (), plane::RoundRobin<Side>, P>,
    pub(in crate::conn) data: &'map mut Data<'d>,
}

type Parts<'a, 'd> = (
    Handle,
    &'a mut queue::Entry,
    pool::raw::Lane<'a, send::Buffer<'d>>,
    &'a mut usize,
    &'a mut budget::Budget,
    &'a mut outbound::BufferCache,
);

impl<'map, 'd, P> Occupied<'map, 'd, P> {
    pub(in crate::conn::stream) fn split(&mut self) -> Parts<'_, 'd> {
        use o3::depot;

        let handle = Handle::from_storage(self.entry.handle());
        // SAFETY: this exclusive capability retains a live entry and the lane allocation
        // of its original inseparable owner; the fixed domains were allocated together.
        let lane = unsafe { depot::raw::Proof::new((&mut self.data.lanes, handle.index())) }.into();
        (
            handle,
            self.entry.get_mut(),
            lane,
            &mut self.data.pending,
            &mut self.data.budget,
            &mut self.data.buffers,
        )
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.entry.id()
    }

    pub(in crate::conn) fn state(&self) -> &queue::Entry {
        self.entry.get()
    }

    pub(in crate::conn) fn credit_mut(&mut self) -> &mut queue::Credit<StreamBlock> {
        &mut self.entry.get_mut().credit
    }
}

impl<P> Occupied<'_, '_, P> {
    pub(in crate::conn::stream) fn refresh(&mut self, changed: bool) {
        let active = {
            let entry = self.entry.get();
            entry.is_deferred()
                || entry.has_pending()
                    && matches!(entry.phase(), queue::Phase::Open | queue::Phase::Marked)
        };
        self.entry.set_active(active);
        self.data.schedule.dirty |= changed && active;
    }
}
