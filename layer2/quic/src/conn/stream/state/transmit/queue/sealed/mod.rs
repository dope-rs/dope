use o3::buffer::segments::scatter::lanes;

use crate::wire::varint;
use crate::{
    conn, errors,
    stream::{Batch, cache::BufferCache, release, send::admit},
};
use conn::stream::event::queue::Pending;
use conn::stream::{self, Slot};
use conn::{
    output::control,
    stream::state::transmit::{log, queue},
};
use control::kind::StreamBlock;
use log::journal;

use queue::{Entry, Phase, Storage, budget};

pub(super) mod handle;

impl Occupied<'_, '_> {
    pub(in crate::conn::stream) fn mark_fin(&mut self) {
        let entry = self.entry.get_mut();
        if entry.open().is_ok() {
            entry.phase = Phase::Marked;
            self.schedule(true);
        }
    }

    fn discard<M: release::Mode>(&mut self, log: &mut journal::Journal) -> Batch<M> {
        let (entry, chunks, pending, _, buffers) = self.parts();
        let unsent = entry.pending.len() as usize;
        if let Some(group) = entry.delivery_group.take() {
            log.cancel(group);
        }
        let mut released = Batch::wire_bytes(entry.buffered_len());
        released.drain(chunks, buffers);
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
        observer: &mut release::Bound<'_, I, E>,
    ) {
        self.storage
            .data
            .budget
            .release(released.budget, events, effects);
        observer.notify(released.proof, admit::Source::new(self.id()), cause);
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
        observer: &mut release::Bound<'_, I, E>,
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
        self.release(released, release::Cause::Stopped, events, effects, observer);
        if reset {
            observer.notify(
                Default::default(),
                admit::Source::new(self.id()),
                release::Cause::Reset,
            );
            self.schedule(true);
        }
    }

    pub(in crate::conn) fn reset<E: release::Sink, const TRACKED: usize>(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::State,
        code: errors::Code,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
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
            &mut release::Bound::new(evidence, ()),
        );
        self.schedule(true);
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
        self.release(
            released,
            cause,
            events,
            effects,
            &mut release::Bound::new(evidence, identity),
        );
    }

    pub(in crate::conn::stream) fn reject_early(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::State,
    ) -> Result<(), conn::Error> {
        let entry = self.entry.get_mut();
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
            if let Some(group) = entry.delivery_group.take() {
                log.cancel(group);
            }
            self.storage.data.pending += entry.pending.start().get() as usize;
            entry.pending = varint::Span::from_zero(entry.pending.end());
            if matches!(entry.phase(), Phase::Sent) {
                entry.phase = Phase::Marked;
            }
        }
        Ok(())
    }
}

pub(in crate::conn) struct Occupied<'map, 'd> {
    pub(super) entry: Slot<'map>,
    pub(super) storage: &'map mut Storage<'d>,
}

type Parts<'a, 'd> = (
    &'a mut Entry,
    lanes::Binding<'a, 'd>,
    &'a mut usize,
    &'a mut budget::Budget,
    &'a mut BufferCache,
);

impl<'map, 'd> Occupied<'map, 'd> {
    pub(in crate::conn::stream::state::transmit) fn parts(&mut self) -> Parts<'_, 'd> {
        let Storage { lanes, data } = &mut *self.storage;
        let Ok(lane) = lanes.try_bind_mut(self.entry.index()) else {
            unreachable!("lane")
        };
        (
            self.entry.get_mut(),
            lane,
            &mut data.pending,
            &mut data.budget,
            &mut data.buffers,
        )
    }

    pub(in crate::conn::stream::state::transmit) fn into_entry(self) -> Slot<'map> {
        self.entry
    }

    pub(in crate::conn::stream::state::transmit) fn try_extend(
        &self,
        len: usize,
    ) -> Option<(varint::Span, usize)> {
        Some((
            self.state().pending.try_extend(len as u64)?,
            self.storage.data.pending.checked_add(len)?,
        ))
    }

    pub(in crate::conn::stream::state::transmit) fn schedule(&mut self, active: bool) {
        self.entry.set_active(active);
        self.storage.data.schedule.dirty |= active;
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

    pub(in crate::conn::stream) fn refresh(&mut self) {
        let entry = self.entry.get();
        let active = entry.is_deferred()
            || entry.has_pending() && matches!(entry.phase(), Phase::Open | Phase::Marked);
        self.schedule(active);
    }
}
