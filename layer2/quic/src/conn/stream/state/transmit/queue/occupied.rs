use crate::conn::machine::storage;
use o3::depot::queue::pool;

use crate::wire::varint;
use crate::{
    conn, errors,
    stream::{outbound, release, send},
};
use conn::stream::event::queue::Pending;
use conn::stream::{self, Error, resident};
use conn::{
    output::control,
    stream::state::transmit::{log, queue},
};
use control::kind::StreamBlock;
use log::journal;
use outbound::chunk;
use queue::{Data, Handle, Side, budget};
use release::batch;
use resident::slot::{plane, store};
use send::admit;
use std::num::NonZero;

#[derive(Default)]
pub(in crate::conn::stream::state::transmit) struct Cursor {
    pub(in crate::conn::stream::state::transmit) index:
        Option<o3::depot::arena::linked::raw::Index>,
    pub(in crate::conn::stream::state::transmit) start: u64,
    pub(in crate::conn::stream::state::transmit) segments:
        o3::buffer::segments::scatter::raw::Position,
}

impl Cursor {
    pub(in crate::conn::stream::state::transmit) fn clear(&mut self) {
        self.index = None;
    }
}

impl queue::Entry {
    fn defer_reset(&mut self, code: errors::Code) -> bool {
        let reset = self.reset_stream.defer_if_empty(code);
        if reset {
            self.reset_error = Some((*code.as_varint()).into());
        }
        reset
    }
}

impl<'d, P> Occupied<'_, 'd, P> {
    pub(in crate::conn::stream::state::transmit) fn mark_fin(&mut self) {
        if self.entry.get().open().is_ok() {
            self.entry.get_mut().finish = outbound::Finish::Marked;
            self.entry.refresh(&mut self.data.dirty, true);
        }
    }

    /// The packet issuer retains limit in the original output and excludes
    /// the maximum STREAM header from take before selecting this source.
    pub(in crate::conn) unsafe fn write<W: control::encode::Transaction>(
        &mut self,
        take: usize,
        out: &mut W,
        limit: usize,
    ) -> Result<Option<(Handle, outbound::Written)>, W::ExactError> {
        use conn::stream::state::transmit::Prepared;

        let id = self.id();
        let (handle, entry, chunks, _, _, _) = self.split();
        let (prefix, pending) = entry.pending.split_prefix(take as u64);
        let range = outbound::Range::new(prefix, entry.boundary(prefix.len() as usize));
        let before = out.as_ref().len();
        if range.len() == 0 {
            let offset =
                varint::VarInt::from_bounded(o3::base::num::bounded::U64::mask(range.offset()));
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
        Ok(Some((
            handle,
            outbound::Written {
                pending,
                wire_len,
                bytes: range.len_usize() as u16,
                boundary: range.boundary(),
            },
        )))
    }

    fn discard<M: release::Mode>(&mut self, log: &mut journal::Journal) -> batch::Batch<M> {
        let (_, entry, mut chunks, pending, _, buffers) = self.split();
        let unsent = entry.pending.len() as usize;
        if let Some(group) = entry.delivery_group.take() {
            log.cancel(group);
        }
        entry.cursor.clear();
        let mut released = batch::Batch::wire_bytes(entry.buffered_len());
        while let Some(front) = chunks.front_mut() {
            released.release(front, buffers);
        }
        entry.base_offset = entry.pending.start();
        entry.pending = crate::wire::varint::Span::empty(entry.base_offset);
        entry.front = 0;
        *pending -= unsent;
        released
    }

    fn release<I: Copy, E: release::Sink<I>, const TRACKED: usize>(
        &mut self,
        released: batch::Batch<E::Mode>,
        cause: release::Cause,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
        identity: I,
    ) {
        self.data.budget.release(released.budget, events, effects);
        evidence.release(
            identity,
            released.proof,
            admit::Source::new(self.id()),
            cause,
        );
    }

    pub(in crate::conn::stream::state::transmit) fn stop_reset<
        I: Copy,
        E: release::Sink<I>,
        const TRACKED: usize,
    >(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::Pending,
        code: errors::Code,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
        identity: I,
    ) {
        self.entry.get_mut().stop_error = Some((*code.as_varint()).into());
        let released = self.discard::<E::Mode>(log);
        let reset = self.entry.get_mut().defer_reset(code);
        control.remove(&mut self.entry.get_mut().credit.blocked);
        self.release(
            released,
            release::Cause::Stopped,
            events,
            effects,
            evidence,
            identity,
        );
        if reset {
            evidence.release(
                identity,
                Default::default(),
                admit::Source::new(self.id()),
                release::Cause::Reset,
            );
            self.entry.refresh(&mut self.data.dirty, true);
        }
    }

    pub(in crate::conn::stream::state::transmit) fn reset<
        I: Copy,
        E: release::Sink<I>,
        const TRACKED: usize,
    >(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::Pending,
        code: errors::Code,
        events: &mut Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut E,
        identity: I,
    ) {
        if !self.entry.get_mut().defer_reset(code) {
            return;
        }
        let released = self.discard::<E::Mode>(log);
        control.remove(&mut self.entry.get_mut().credit.blocked);
        self.release(
            released,
            release::Cause::Reset,
            events,
            effects,
            evidence,
            identity,
        );
        self.entry.refresh(&mut self.data.dirty, true);
    }

    pub(in crate::conn::stream::state::transmit) fn close<
        I: Copy,
        E: release::Sink<I>,
        const TRACKED: usize,
    >(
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

    pub(in crate::conn::stream::state::transmit) fn reject_early(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::Pending,
    ) -> Result<(), conn::Error> {
        use crate::wire::varint;
        let (_, entry, _, pending, _, _) = self.split();
        if let Some(code) = entry.reset_error() {
            entry.reset_stream.defer(control, code);
            entry.front = 0;
            entry.base_offset = varint::VarInt::ZERO;
            entry.pending = varint::Span::ZERO;
            entry.finish = outbound::Finish::More;
        } else {
            if entry.base_offset != varint::VarInt::ZERO
                || matches!(entry.finish, outbound::Finish::Acked)
            {
                return Err(conn::Error::ProtocolViolation);
            }
            let bytes = entry.buffered_len() - entry.pending.len() as usize;
            let next = *pending + bytes;
            if let Some(group) = entry.delivery_group.take() {
                log.cancel(group);
            }
            entry.pending = varint::Span::from_zero(entry.pending.end());
            if matches!(entry.finish, outbound::Finish::Sent) {
                entry.finish = outbound::Finish::Marked;
            }
            *pending = next;
        }
        Ok(())
    }
}

impl<'d> Occupied<'_, 'd, journal::Insert> {
    pub(in crate::conn::stream::state::transmit) fn delivery_group(
        &mut self,
    ) -> (Handle, &mut Option<storage::Key<log::GroupTag>>) {
        (
            Handle::from_storage(self.entry.handle()),
            &mut self.entry.get_mut().delivery_group,
        )
    }

    pub(in crate::conn::stream::state::transmit) fn publish(mut self, written: outbound::Written) {
        let entry = self.entry.get_mut();
        entry.pending = written.pending;
        if matches!(written.boundary, send::Boundary::End) {
            entry.finish = outbound::Finish::Sent;
        }
        self.entry.refresh(&mut self.data.dirty, false);
    }
}

pub(in crate::conn) struct Occupied<'map, 'd, P = ()> {
    pub(in crate::conn::stream::state::transmit) entry:
        store::Occupied<'map, Side, queue::Entry, (), plane::RoundRobin<Side>, P>,
    pub(in crate::conn::stream::state::transmit) data: &'map mut Data<'d>,
}

pub(in crate::conn::stream::state::transmit) type Parts<'a, 'd> = (
    Handle,
    &'a mut queue::Entry,
    pool::raw::Lane<'a, chunk::Node<'d>>,
    &'a mut usize,
    &'a mut budget::Budget,
    &'a mut outbound::BufferCache,
);

impl<'map, 'd, P> Occupied<'map, 'd, P> {
    pub(in crate::conn::stream::state::transmit) fn split(&mut self) -> Parts<'_, 'd> {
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

impl<'d> Occupied<'_, 'd> {
    pub(in crate::conn::stream::state::transmit) fn copy(
        &mut self,
        data: &[u8],
    ) -> Result<(), Error> {
        use crate::stream::outbound::Charge;
        use o3::depot::capacity::Shortage;
        let (_, entry, mut chunks, pending, budget, buffers) = self.split();
        entry.open().map_err(Error::Discarded)?;
        budget
            .admit(Charge::for_copy(data))
            .map_err(|error| match error {
                budget::Denied::Blocked => Error::Capacity,
                budget::Denied::TooLarge => Error::ValueOutOfRange,
            })?;
        let Some(append) = entry.pending.try_extend(data.len() as u64) else {
            return Err(Error::ValueOutOfRange);
        };
        let Some(next) = pending.checked_add(data.len()) else {
            return Err(Error::ValueOutOfRange);
        };
        let Some(vacant) = chunks.vacant() else {
            return Err(Error::Chunks(Shortage {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
        };
        let buffer = buffers.copy(data).map_err(|error| Error::Allocation {
            error,
            requested: data.len(),
        })?;
        let charge = Charge::for_buffer(&buffer);
        match budget.admit(charge) {
            Ok(()) => {}
            Err(error) => {
                budget.recycle(buffers, buffer);
                return Err(match error {
                    budget::Denied::Blocked => Error::Capacity,
                    budget::Denied::TooLarge => Error::ValueOutOfRange,
                });
            }
        }
        vacant.append(buffer);
        budget.commit(charge, buffers);
        entry.append(append, send::Boundary::More);
        *pending = next;
        self.entry.refresh(&mut self.data.dirty, true);
        Ok(())
    }
}

impl<P> queue::Slot<'_, P> {
    pub(in crate::conn::stream::state::transmit) fn refresh(
        &mut self,
        dirty: &mut bool,
        changed: bool,
    ) {
        let active = {
            let entry = self.get_mut();
            entry.is_deferred()
                || entry.has_pending()
                    && matches!(entry.phase(), queue::Phase::Open | queue::Phase::Marked)
        };
        self.set_active(active);
        *dirty |= changed && active;
    }
}
