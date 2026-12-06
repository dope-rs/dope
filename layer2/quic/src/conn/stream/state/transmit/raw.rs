use crate::conn::output::{control, journals, transmit};
use crate::{conn, stream, wire};
use conn::stream::{
    Admission,
    state::transmit::{State, queue, state::Selection},
};
use o3::base::num::bounded;
use o3::depot;
use queue::{Handle, budget};
use std::num::NonZero;
use wire::varint;

use crate::stream::outbound;
use conn::output::control::encode;
use o3::{buffer, depot::queue::pool};
use std::{mem::MaybeUninit, ptr};
use stream::send;
use wire::{frame, stream::Id};

struct Prepared<'source, 'd> {
    cursor: &'source mut queue::Cursor,
    chunks: pool::View<'source, send::Buffer<'d>>,
    range: outbound::Range,
    start: u64,
}

// SAFETY: the only issuers are the original Entry's fresh prefix and the
// same State's active journal node after its owner-generation lookup.
// Their exclusive loan retains the exact initialized lane until this write.
unsafe impl buffer::raw::Initializer for Prepared<'_, '_> {
    fn len(&self) -> usize {
        self.range.len_usize()
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        use o3::buffer::{raw::Chunks as _, segments::scatter};
        use o3::depot::{index::Initialized, raw::Proof};

        let length = target.len();
        let mut left = length;
        if left == 0 {
            return;
        }
        let mut target = target.as_mut_ptr();
        let offset = self.range.offset();
        let (mut nodes, mut start) = match self.cursor.index {
            Some(index) if self.cursor.start <= offset => {
                // SAFETY: the original cursor still names a member of this lane.
                let nodes =
                    unsafe { Proof::<_, Initialized<()>>::new((self.chunks, index)) }.into();
                (nodes, self.cursor.start)
            }
            _ => (self.chunks.iter(), self.start),
        };
        let mut skip = (offset - start) as usize;
        while let Some((index, segment)) = nodes.next_entry() {
            let len = segment.len();
            if skip >= len {
                skip -= len;
                start += len as u64;
                continue;
            }
            let first = left == length;
            if first && self.cursor.index != Some(index) {
                self.cursor.segments = scatter::raw::Position::new();
                self.cursor.index = Some(index);
                self.cursor.start = start;
            }
            let take = left.min(len - skip);
            let bytes = match segment {
                send::Buffer::Inline(bytes) => Some(bytes.as_ref()),
                send::Buffer::Copied(bytes) => Some(bytes.as_slice()),
                send::Buffer::Owned(bytes) => Some(bytes.as_slice()),
                send::Buffer::Allocated(bytes) => Some(bytes.as_ref()),
                send::Buffer::Complete(bytes) => Some(bytes.as_ref()),
                send::Buffer::Retained(source) => {
                    // SAFETY: this source retains the original rebased checkpoint.
                    let mut cursor = if first {
                        unsafe { source.resume(&mut self.cursor.segments, skip) }
                    } else {
                        source.chunks()
                    };
                    for bytes in scatter::Take::<_>::new(&mut cursor, take) {
                        let bytes = bytes.bytes();
                        // SAFETY: the admitted destination and selected source
                        // retain disjoint initialized intervals of this exact length.
                        unsafe {
                            ptr::copy_nonoverlapping(bytes.as_ptr(), target.cast(), bytes.len());
                            target = target.add(bytes.len());
                        }
                    }
                    None
                }
            };
            if let Some(bytes) = bytes {
                // SAFETY: skip < len and take <= len - skip; the original Node
                // owns this initialized interval and the target admits all remaining bytes.
                unsafe {
                    ptr::copy_nonoverlapping(bytes.as_ptr().add(skip), target.cast(), take);
                    target = target.add(take);
                }
            }
            left -= take;
            if left == 0 {
                return;
            }
            skip = 0;
            start += len as u64;
        }
    }
}

impl<'a, 'd> Prepared<'a, 'd> {
    fn new(
        entry: &'a mut queue::Entry,
        chunks: pool::raw::Lane<'a, send::Buffer<'d>>,
        range: outbound::Range,
    ) -> Self {
        Self {
            cursor: &mut entry.cursor,
            chunks: chunks.into(),
            range,
            start: entry.base_offset.get() - entry.front as u64,
        }
    }

    /// The same packet issuer admitted the header and this source interval.
    unsafe fn write<W: encode::raw::Transaction>(
        self,
        id: Id,
        out: &mut W,
    ) -> Result<(), W::ExactError> {
        let mut ty = frame::TYPE_STREAM_BASE | frame::STREAM_FLAG_LEN;
        if matches!(self.range.boundary(), send::Boundary::End) {
            ty |= frame::STREAM_FLAG_FIN;
        }
        let offset = self.range.offset();
        let offset = if offset == 0 {
            Default::default()
        } else {
            ty |= frame::STREAM_FLAG_OFF;
            varint::VarInt::from_bounded(bounded::U64::mask(offset)).pack()
        };
        let len = varint::VarInt::from_bounded(bounded::U64::mask(self.range.len()));
        // SAFETY: the original fresh or active journal range retains its
        // source, and its complete wire length fits this unchanged packet suffix.
        unsafe {
            out.write([
                &[ty],
                id.varint().pack().as_ref(),
                offset.as_ref(),
                len.pack().as_ref(),
            ])?;
            if len != varint::VarInt::ZERO {
                out.initialize(self)?;
            }
        }
        Ok(())
    }
}

type Parts<'a, 'd> = (
    &'a mut queue::Entry,
    pool::raw::Lane<'a, send::Buffer<'d>>,
    &'a mut usize,
    &'a mut budget::Budget,
    &'a mut outbound::BufferCache,
);

pub(in crate::conn::stream) fn parts<'a, 'd, P>(
    sender: &'a mut queue::Occupied<'_, 'd, P>,
) -> Parts<'a, 'd> {
    // SAFETY: the occupied entry exclusively retains its original, identically indexed native lane.
    let lane =
        unsafe { depot::raw::Proof::new((&mut sender.data.lanes, sender.entry.index())) }.into();
    (
        sender.entry.get_mut(),
        lane,
        &mut sender.data.pending,
        &mut sender.data.budget,
        &mut sender.data.buffers,
    )
}

// SAFETY: Live retains the original composite owner, generation and operation;
// both disjoint field loans remain in the resulting occupied capability.
unsafe impl<'a, 'd, P> depot::raw::Project<Handle, P> for &'a mut queue::Map<'d> {
    type Output = queue::Occupied<'a, 'd, P>;

    unsafe fn project(self, handle: Handle) -> Self::Output {
        let entry = unsafe { depot::raw::Project::<_, P>::project(&mut self.core, handle.0) };
        queue::Occupied {
            entry,
            data: &mut self.data,
        }
    }
}

pub(in crate::conn::stream) fn publish<'a, 'd, W: send::raw::Batch<'d>, const TRACKED: usize>(
    input: Admission<'a, 'd, W, TRACKED>,
) -> conn::Effects<TRACKED, &'a mut u8> {
    let Admission {
        owner,
        map,
        handle,
        chunks,
        append,
        next,
        charge,
        effects,
    } = input;
    // SAFETY: the retained map and slot are unchanged since this batch was admitted.
    let mut sender = unsafe { depot::raw::Project::<_, ()>::project(map, handle) };
    let (entry, lane, pending, budget, buffers) = parts(&mut sender);
    // SAFETY: admission retains the very same batch, count and exclusive lane.
    let boundary = unsafe { W::publish(owner, lane.reserve(chunks)) };
    budget.commit(charge, buffers);
    entry.append(append, boundary);
    *pending = next;
    sender.refresh(true);
    effects
}

/// # Safety
/// The active node owns this initialized range and its complete wire encoding fits out.
pub(super) unsafe fn replay<W: encode::raw::Transaction>(
    map: &mut queue::Map<'_>,
    owner: Handle,
    range: outbound::Range,
    out: &mut W,
) -> Result<bool, W::ExactError> {
    let Some(mut sender) = map.occupied(owner) else {
        return Ok(false);
    };
    let id = sender.id();
    let (entry, chunks, _, _, _) = parts(&mut sender);
    let mut cursor = queue::Cursor::default();
    let source = Prepared {
        cursor: &mut cursor,
        chunks: chunks.into(),
        range,
        start: entry.base_offset.get() - entry.front as u64,
    };
    unsafe { source.write(id, out)? };
    Ok(true)
}

/// The packet issuer retains limit in the original output and excludes
/// the maximum STREAM header from take before selecting this source.
unsafe fn write_fresh<W: encode::raw::Transaction, P>(
    sender: &mut queue::Occupied<'_, '_, P>,
    take: usize,
    out: &mut W,
    limit: usize,
) -> Result<Option<outbound::Written>, W::ExactError> {
    let id = sender.id();
    let (entry, chunks, _, _, _) = parts(sender);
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
    let source = Prepared::new(entry, chunks, range);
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

/// The active connection lends its cleared BASE_PMTU scratch and the packet's admitted suffix.
pub(super) fn select<
    const EARLY: bool,
    W: encode::raw::Transaction,
    const C: usize,
    const S: usize,
>(
    state: &mut State<'_>,
    control: &mut control::State,
    unbound: bool,
    batch: Selection<'_, '_, C, S>,
    capacity: journals::Demand,
    frames: &mut W,
) -> Result<u64, transmit::Admission> {
    let (packet, slots) = batch.into_parts();
    let retries = packet.streams.len();
    let controls = &mut packet.controls;
    let selected = &mut *packet.selected;
    let limit = frames.as_ref().len() + frames.remaining();
    let pending = &state.scratch_pending;
    let mut index = usize::from(state.map.data.schedule.start);
    let mut left = pending.len();
    let rows = selected.spare_capacity_mut().as_chunks_mut::<4>().0;
    let mut count = 0;
    let mut bytes = 0;
    loop {
        if left == 0 {
            if count == 0 {
                state.map.data.schedule.consumed = true;
            }
            break;
        }
        let Some(handle) = pending.get(index) else {
            index = 0;
            continue;
        };
        if retries + count >= usize::from(capacity.streams.get()) || controls.len() + count == slots
        {
            break;
        }
        if !state.deliveries.has_room(count + 1) {
            break;
        }
        let row = index as u8;
        index += 1;
        left -= 1;
        let Some(mut occupied) = state.map.occupied(*handle) else {
            continue;
        };
        let (credit, boundary) = {
            let entry = occupied.state();
            if !matches!(entry.phase(), queue::Phase::Open | queue::Phase::Marked) {
                continue;
            }
            (
                entry
                    .credit()
                    .limit()
                    .get()
                    .saturating_sub(entry.pending.start().get()),
                entry.boundary(0),
            )
        };
        let budget = if EARLY && unbound {
            u64::MAX
        } else {
            state.peer.budget(bytes)
        };
        let flow = credit.min(budget);
        if flow == 0 && matches!(boundary, send::Boundary::More) {
            if !EARLY {
                let pending = occupied.state().has_pending();
                if budget == 0
                    && controls.len() < usize::from(capacity.controls.get())
                    && let Some(slot) = controls.vacancy()
                    && !slot.as_slice().iter().any(encode::Written::is_blocked)
                {
                    encode::blocked(control, &mut state.peer.data_credit, None, frames, slot)?;
                }
                if credit == 0
                    && pending
                    && controls.len() < usize::from(capacity.controls.get())
                    && controls.len() + count < slots
                    && let Some(slot) = controls.vacancy()
                {
                    let id = occupied.id();
                    let credit = occupied.credit_mut();
                    encode::blocked(control, credit, Some(id), frames, slot)?;
                }
            }
            continue;
        }
        let room = limit.saturating_sub(
            frames
                .as_ref()
                .len()
                .saturating_add(conn::STREAM_FRAME_OVERHEAD),
        );
        let take = flow.min(room as u64) as usize;
        if take == 0 && matches!(boundary, send::Boundary::More) {
            break;
        }
        let entry = occupied.state();
        if !entry.has_pending() {
            continue;
        }
        // SAFETY: take leaves the maximum STREAM header in this same
        // admitted packet; the original occupied entry issues the source.
        let Some(written) =
            unsafe { write_fresh(&mut occupied, take, frames, limit) }.map_err(|error| {
                transmit::Admission::Payload {
                    error: error.into(),
                    requested: limit,
                }
            })?
        else {
            break;
        };
        bytes += u64::from(written.len());
        // SAFETY: the whole turn admits at most MAX_FRAMES_PER_PACKET four-byte selections.
        unsafe {
            *rows.get_unchecked_mut(count) = written.selection(row).map(MaybeUninit::new);
        }
        count += 1;
        if EARLY && limit.saturating_sub(frames.as_ref().len()) <= conn::STREAM_FRAME_OVERHEAD {
            break;
        }
    }
    // SAFETY: exactly one complete selection was written for each accepted range.
    unsafe { selected.set_len(count * 4) };
    Ok(bytes)
}
