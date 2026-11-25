use o3::{
    alloc,
    buffer::{self, write},
    depot::queue::pool,
};

use crate::wire::stream::Id;
use crate::{
    conn, errors,
    stream::{outbound, release, send},
};
use conn::stream::event::queue::Pending;
use conn::stream::{self, Error, resident, state::resident::Table};
use conn::{
    output::control,
    stream::state::transmit::{log, queue},
};
use control::kind::StreamBlock;
use log::journal;
use outbound::chunk;
use queue::{Data, Handle, Removal, Side, budget, recycle};
use release::batch;
use resident::slot::{plane, store};
use send::admit;
use std::num::NonZero;

pub(crate) struct Appended(());

#[derive(Default)]
pub(super) struct Cursor {
    index: Option<o3::depot::arena::linked::slots::Index>,
    start: u64,
    segments: o3::buffer::segments::scatter::raw::Position,
}

impl Cursor {
    pub(super) fn clear(&mut self) {
        self.index = None;
    }

    #[inline(always)]
    fn copy<D: buffer::raw::Segment>(
        &mut self,
        source: &outbound::Sender,
        chunks: pool::View<'_, chunk::Node<D>>,
        range: outbound::Range,
        out: &mut write::Append<'_>,
    ) -> Result<Option<Appended>, alloc::Error> {
        use o3::buffer::{raw::Chunks as _, segments::scatter};
        use o3::depot::{index::Initialized, raw::Proof};
        use write::Sink as _;

        let length = range.len_usize();
        let mut left = length;
        if left == 0 {
            return Ok(Some(Appended(())));
        }
        let offset = range.offset();
        if offset < source.base_offset() {
            return Ok(None);
        }
        let (mut nodes, mut start) = match self.index {
            Some(index) if self.start <= offset => {
                // SAFETY: this occupied owner's saved member remains in its exact lane.
                let nodes = unsafe { Proof::<_, Initialized<()>>::new((chunks, index)) }.into();
                (nodes, self.start)
            }
            _ => (chunks.iter(), source.head_offset()),
        };
        let mut skip = (offset - start) as usize;
        while let Some((index, segment)) = nodes.next_with_index() {
            let len = segment.len();
            if skip >= len {
                skip -= len;
                start += len as u64;
                continue;
            }
            let first = left == length;
            if first && self.index != Some(index) {
                self.segments = scatter::raw::Position::new();
                self.index = Some(index);
                self.start = start;
            }
            let take = left.min(len - skip);
            let bytes = match segment {
                chunk::Node::Buffer(buffer) => Some(buffer.as_slice()),
                chunk::Node::Segments(owners) => match owners.members() {
                    buffer::segments::Members::One(owner) => Some(owner.as_ref()),
                    buffer::segments::Members::Many(owners) => {
                        // SAFETY: node changes clear and exact prefix retirement rebases this checkpoint;
                        // the retained chain suffix owns skip < len and take <= len - skip.
                        let mut cursor = if first {
                            unsafe { self.segments.resume(owners.as_chain(), skip) }
                        } else {
                            owners.as_chain().chunks()
                        };
                        for bytes in scatter::Take::new(&mut cursor, take) {
                            out.write_slice(bytes.bytes())?;
                        }
                        None
                    }
                },
            };
            if let Some(bytes) = bytes {
                let Some(bytes) = bytes.get(skip..skip + take) else {
                    return Ok(None);
                };
                out.write_slice(bytes)?;
            }
            left -= take;
            if left == 0 {
                return Ok(Some(Appended(())));
            }
            skip = 0;
            start += len as u64;
        }
        Ok(None)
    }
}

impl queue::Entry {
    fn defer_reset(&mut self, code: errors::Code) -> bool {
        let reset = self.reset_stream.defer_if_empty(code);
        if reset {
            self.stream.record_reset(code);
        }
        reset
    }
}

/// A returned prefix and the original queue budget that still accounts for it.
#[must_use]
pub(in crate::conn::stream::state::transmit) struct Released<'a, M: release::Mode> {
    source: admit::Source,
    budget: &'a mut budget::Budget,
    batch: batch::Batch<M>,
}

impl<'a, M: release::Mode> Released<'a, M> {
    /// The occupied owner retains its contribution to the aggregate through draining.
    #[inline(always)]
    fn discard<D: buffer::raw::Segment>(
        id: Id,
        (_, entry, mut chunks, pending, budget, buffers): Parts<'a, D>,
        log: &mut journal::Journal,
    ) -> (Self, &'a mut queue::Entry) {
        let bytes = entry.view().unsent_len();
        if let Some(group) = entry.delivery_group.take() {
            log.cancel(group);
        }
        entry.cursor.clear();
        let batch = entry.stream.discard_all::<M>(&mut chunks, buffers);
        *pending -= bytes;
        (
            Self {
                source: admit::Source::new(id),
                budget,
                batch,
            },
            entry,
        )
    }

    pub(in crate::conn::stream::state::transmit) fn commit<E: release::Sink<Mode = M>>(
        self,
        cause: release::Cause,
        events: &mut Pending,
        evidence: &mut E,
    ) {
        let batch::Batch { budget, proof } = self.batch;
        self.budget.release(budget, events);
        evidence.release(proof, self.source, cause);
    }
}

/// Admission retains this queue's sender and aggregate until both are committed.
pub(super) struct Append<'a> {
    stream: outbound::Append<'a>,
    pending: &'a mut usize,
    next: usize,
}

impl<'a> Append<'a> {
    pub(super) fn new(
        open: outbound::Open<'a>,
        pending: &'a mut usize,
        bytes: usize,
    ) -> Option<Self> {
        let stream = open.plan_append(bytes)?;
        let next = pending.checked_add(bytes)?;
        Some(Self {
            stream,
            pending,
            next,
        })
    }

    pub(super) fn commit(self, boundary: send::Boundary) {
        self.stream.commit(boundary);
        *self.pending = self.next;
    }
}

pub(crate) struct Publication<'a> {
    sender: &'a mut outbound::Sender,
    written: outbound::Written,
}

impl<'a> Publication<'a> {
    pub(crate) fn into_parts(self) -> (&'a mut outbound::Sender, outbound::Written) {
        (self.sender, self.written)
    }
}

pub(crate) struct Reclaim<'a, D: buffer::raw::Segment> {
    sender: &'a mut outbound::Sender,
    chunks: pool::Lane<'a, chunk::Node<D>>,
    buffers: &'a mut outbound::BufferCache,
    run: log::Acknowledged,
}

impl<'a, D: buffer::raw::Segment> Reclaim<'a, D> {
    pub(crate) fn into_parts(
        self,
    ) -> (
        &'a mut outbound::Sender,
        pool::Lane<'a, chunk::Node<D>>,
        &'a mut outbound::BufferCache,
        log::Acknowledged,
    ) {
        (self.sender, self.chunks, self.buffers, self.run)
    }
}

impl<D: buffer::raw::Segment, P> Occupied<'_, D, P> {
    pub(in crate::conn::stream::state::transmit) fn mark_fin(&mut self) {
        if let Ok(open) = self.entry.get_mut().open() {
            open.mark_fin();
            self.entry.refresh(&mut self.data.dirty, true);
        }
    }

    pub(in crate::conn::stream::state::transmit) fn write(
        &mut self,
        selected: outbound::Prepared,
        out: &mut write::Append<'_>,
        limit: usize,
    ) -> Result<Option<(Handle, outbound::Written)>, alloc::Error> {
        let id = self.id();
        let (handle, entry, chunks, _, _, _) = self.split();
        Ok(selected
            .write(out, limit, id, |range, out| {
                entry.cursor.copy(&entry.stream, chunks.into(), range, out)
            })?
            .map(|written| (handle, written)))
    }

    pub(in crate::conn) fn write_range(
        &mut self,
        range: outbound::Range,
        out: &mut write::Append<'_>,
        limit: usize,
    ) -> Result<bool, alloc::Error> {
        let id = self.id();
        let (_, entry, chunks, _, _, _) = self.split();
        Ok(range
            .write(out, limit, id, |range, out| {
                Cursor::default().copy(&entry.stream, chunks.into(), range, out)
            })?
            .is_some())
    }

    pub(in crate::conn::stream::state::transmit) fn stop<E: release::Sink>(
        &mut self,
        log: &mut journal::Journal,
        code: errors::Code,
    ) -> (Released<'_, E::Mode>, &mut queue::Entry) {
        let id = self.id();
        let parts = self.split();
        parts.1.stream.record_stop(code);
        Released::discard(id, parts, log)
    }

    pub(in crate::conn::stream::state::transmit) fn stop_reset<E: release::Sink>(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::Pending,
        code: errors::Code,
    ) -> (Released<'_, E::Mode>, bool) {
        let (released, entry) = self.stop::<E>(log, code);
        let reset = entry.defer_reset(code);
        control.remove(&mut entry.credit.blocked);
        (released, reset)
    }

    pub(in crate::conn::stream::state::transmit) fn reset<E: release::Sink>(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::Pending,
        code: errors::Code,
    ) -> Option<Released<'_, E::Mode>> {
        let id = self.id();
        let parts = self.split();
        if !parts.1.defer_reset(code) {
            return None;
        }
        let (released, entry) = Released::discard(id, parts, log);
        control.remove(&mut entry.credit.blocked);
        Some(released)
    }

    /// Replayed bytes remain charged to this same queue's bounded budget.
    pub(in crate::conn::stream::state::transmit) fn reject_early(
        &mut self,
        log: &mut journal::Journal,
        control: &mut control::Pending,
    ) -> Result<(), conn::Error> {
        let (_, entry, _, pending, _, _) = self.split();
        if let Some(error) = entry.reset_error() {
            entry.reset_stream.defer(control, error);
            entry.stream.reject_reset();
        } else {
            let replay = entry
                .stream
                .try_replay()
                .map_err(|_| conn::Error::ProtocolViolation)?;
            let next = *pending + replay.bytes();
            if let Some(group) = entry.delivery_group.take() {
                log.cancel(group);
            }
            replay.commit();
            *pending = next;
        }
        Ok(())
    }
}

impl<D: buffer::raw::Segment> Occupied<'_, D, journal::Insert> {
    pub(in crate::conn::stream::state::transmit) fn delivery_group(
        &mut self,
    ) -> (Handle, &mut Option<log::GroupId>) {
        (
            Handle::from_storage(self.entry.handle()),
            &mut self.entry.get_mut().delivery_group,
        )
    }

    pub(in crate::conn::stream::state::transmit) fn publish(mut self, written: outbound::Written) {
        outbound::Sender::publish(Publication {
            sender: &mut self.entry.get_mut().stream,
            written,
        });
        self.entry.refresh(&mut self.data.dirty, false);
    }
}

impl<'map, D: buffer::raw::Segment> Occupied<'map, D> {
    pub(in crate::conn::stream::state::transmit) fn ack<E: release::Sink>(
        ack: log::Ack<'_, 'map, D>,
        events: &mut Pending,
        evidence: &mut E,
    ) -> (Id, outbound::Acked<()>, Self) {
        let (mut sender, run) = ack.into_parts();
        let id = sender.id();
        let (_, entry, mut chunks, _, budget, buffers) = sender.split();
        let acked = outbound::Sender::ack::<E, D>(Reclaim {
            sender: &mut entry.stream,
            chunks: chunks.borrow_mut(),
            buffers,
            run,
        });
        let start = entry.stream.head_offset();
        if entry.cursor.index.is_some()
            && let Some(removed) = NonZero::new(start.saturating_sub(entry.cursor.start) as usize)
        {
            match pool::View::from(&chunks).iter().next_with_index() {
                Some((index, chunk::Node::Segments(owners)))
                    if entry.cursor.index == Some(index)
                        && matches!(owners.members(), buffer::segments::Members::Many(_)) =>
                {
                    // SAFETY: this uninterrupted lane loan allows only prefix removal before lookup.
                    // The same live head retains this checkpoint's unchanged chain suffix.
                    unsafe {
                        entry.cursor.segments.rebase_prefix(removed);
                    }
                    entry.cursor.start = start;
                }
                _ => entry.cursor.clear(),
            }
        }
        let (batch, closed) = match acked {
            outbound::Acked::Live(batch) => (batch, false),
            outbound::Acked::Closed(batch) => (batch, true),
        };
        let acked = if closed {
            entry.delivery_group = None;
            outbound::Acked::Closed(())
        } else {
            outbound::Acked::Live(())
        };
        Released {
            source: admit::Source::new(id),
            budget,
            batch,
        }
        .commit(release::Cause::Acked, events, evidence);
        (id, acked, sender)
    }
}

pub(in crate::conn) struct Occupied<'map, D: buffer::raw::Segment, P = ()> {
    pub(in crate::conn::stream::state::transmit) entry: store::Occupied<'map, Side, queue::Entry, (), plane::RoundRobin<Side>, P>,
    pub(in crate::conn::stream::state::transmit) data: &'map mut Data<D>,
}

type Parts<'a, D> = (
    Handle,
    &'a mut queue::Entry,
    pool::Lane<'a, chunk::Node<D>>,
    &'a mut usize,
    &'a mut budget::Budget,
    &'a mut outbound::BufferCache,
);

impl<'map, D: buffer::raw::Segment, P> Occupied<'map, D, P> {
    pub(super) fn split(&mut self) -> Parts<'_, D> {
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

impl<'map, D: buffer::raw::Segment> Occupied<'map, D> {
    pub(in crate::conn::stream::state::transmit) fn retire(
        retired: log::Retired<'map, D>,
        key: resident::Key,
        registry: &mut Table,
        recycle: recycle::Recycle<'_>,
    ) -> Removal {
        let sender = retired.into_inner();
        let id = sender.entry.id();
        let slot = sender.entry.handle().index();
        if registry.side::<true>().remove(key, id, slot).is_none() {
            return Removal::Absent;
        }
        sender.entry.retire(recycle);
        Removal::Removed
    }
}

impl<D: buffer::raw::Segment> Occupied<'_, D> {
    pub(in crate::conn::stream::state::transmit) fn copy(
        &mut self,
        data: &[u8],
    ) -> Result<(), Error> {
        use crate::stream::outbound::{Charge, chunk::Node};
        use o3::depot::capacity::Shortage;
        let (_, entry, mut chunks, pending, budget, buffers) = self.split();
        let open = entry.open().map_err(Error::Discarded)?;
        budget
            .admit(Charge::for_copy(data))
            .map_err(|error| match error {
                budget::Denied::Blocked => Error::Capacity,
                budget::Denied::TooLarge => Error::ValueOutOfRange,
            })?;
        let Some(append) = Append::new(open, pending, data.len()) else {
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
                budget.recycle(
                    buffers,
                    send::Parts::new(buffer, None, send::Boundary::More),
                );
                return Err(match error {
                    budget::Denied::Blocked => Error::Capacity,
                    budget::Denied::TooLarge => Error::ValueOutOfRange,
                });
            }
        }
        vacant.append(Node::Buffer(buffer));
        budget.commit(charge, buffers);
        append.commit(send::Boundary::More);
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
                || entry.view().has_pending()
                    && matches!(entry.phase(), queue::Phase::Open | queue::Phase::Marked)
        };
        self.set_active(active);
        *dirty |= changed && active;
    }
}
