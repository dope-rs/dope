use o3::depot::arena::slab::key;
use o3::{buffer::segments::scatter, depot::arena::linked};

use crate::wire::varint;
use crate::{
    conn, errors,
    stream::{Batch, outbound, release, send},
};
use conn::stream::event::queue::Pending;
use conn::stream::{self, resident};
use conn::{
    output::control,
    stream::state::transmit::{self, log, queue},
};
use control::kind::StreamBlock;
use log::journal;

use queue::{Data, Handle, Phase, Side};
use resident::slot::{plane, store};
use send::admit;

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

impl<P> Occupied<'_, '_, P> {
    pub(in crate::conn::stream) fn mark_fin(&mut self) {
        if self.entry.get().open().is_ok() {
            self.entry.get_mut().phase = Phase::Marked;
            self.refresh(true);
        }
    }

    fn discard<M: release::Mode>(&mut self, log: &mut journal::Journal) -> Batch<M> {
        let (entry, mut chunks, pending, _, buffers) = transmit::raw::parts(self);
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
        observer: &mut release::Bound<'_, I, E>,
    ) {
        self.data.budget.release(released.budget, events, effects);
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
            self.refresh(true);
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
        use crate::wire::varint;
        let (entry, _, pending, _, _) = transmit::raw::parts(self);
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

impl Occupied<'_, '_, journal::Insert> {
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

impl<P> Occupied<'_, '_, P> {
    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.entry.id()
    }

    pub(in crate::conn) fn state(&self) -> &queue::Entry {
        self.entry.get()
    }

    pub(in crate::conn) fn credit_mut(&mut self) -> &mut queue::Credit<StreamBlock> {
        &mut self.entry.get_mut().credit
    }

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
