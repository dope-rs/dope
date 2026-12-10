mod prepared;

use prepared::Prepared;

use crate::conn::output::{control, journals, transmit};
use crate::{conn, stream, wire};
use conn::stream::{
    Error, Slot,
    state::{
        self, Access,
        resident::sides::Claim,
        streams,
        transmit::{FRAME_FIN, FRAME_WHOLE, queue, state::Selection},
    },
};
use o3::depot;
use queue::{Handle, Target, budget};
use wire::varint;

use crate::stream::outbound;
use conn::output::control::encode;
use conn::stream::state::transmit::State;
use o3::{depot::queue::pool, mem::slot};
use std::mem::MaybeUninit;
use stream::{
    Recv,
    send::{self, admit},
};

pub(in crate::conn) fn submit<
    'd,
    const EXACT_FIRST: bool,
    const CHECK_DIRECTION: bool,
    B: Recv,
    T,
    W,
    E,
    const TRACKED: usize,
>(
    state: &mut state::State<'d, B>,
    target: T,
    owner: W,
    peer: &mut conn::PeerState<TRACKED>,
    ready: bool,
) -> admit::Outcome<W::Rejected, E>
where
    T: Target,
    W: send::raw::Batch<'d>,
    E: From<Error> + From<T::Error>,
{
    let error = 'failed: {
        let params = peer.transport_params.as_ref();
        let effects = &mut peer.reconcile;
        let id = target.into();
        let local = state.local();
        let stream = streams::Relative::new(id, local);
        let table = &mut state.resident;
        let registry = if EXACT_FIRST {
            match target.select(table) {
                Ok(row) => Ok(row),
                Err(error) => break 'failed Some(error.into()),
            }
        } else {
            Err(table)
        };
        if let Err(error) = Access::Send.validate::<CHECK_DIRECTION>(
            stream,
            &state.local_initiated,
            &state.peer_initiated,
            ready,
        ) {
            break 'failed Some(error.into());
        }
        let queue::Map { core, data } = &mut state.transmit.map;
        let queue::Data {
            lanes,
            pending,
            budget,
            ..
        } = data;
        let mut storage = MaybeUninit::uninit();
        let demand;
        let (cause, plan) = 'admit: {
            if state.closed.is_send_done(id, local) {
                break 'admit (admit::Cause::PeerRetired, None);
            }
            demand = match owner.demand(slot::raw::Vacant::new(&mut storage)) {
                Ok(demand) => demand,
                Err(error) => break 'failed Some(Error::Demand(error.into()).into()),
            };
            let charge = demand.charge;
            let chunks = demand.chunks;
            let registry = registry.or_else(|table| target.select(table));
            if let Err(denied) = budget.check(charge) {
                if let Ok(registry) = registry
                    && let Some(cause) = target.terminal(core, registry, stream.is_local())
                {
                    break 'admit (cause, Some(&*demand));
                }
                match denied {
                    budget::Denied::Blocked => {
                        budget.block();
                        break 'failed None;
                    }
                    budget::Denied::TooLarge => break 'failed Some(Error::ValueOutOfRange.into()),
                }
            }
            let mut entry = match registry.and_then(|row| {
                queue::bind::<T, false>(core, row.claim(id), id, stream, params).map_err(Into::into)
            }) {
                Ok(Some(entry)) => entry,
                Ok(None) => break 'admit (admit::Cause::Retired, Some(&*demand)),
                Err(error) => break 'failed Some(error.into()),
            };
            if let Err(cause) = entry.get().open() {
                break 'admit (cause, Some(&*demand));
            }
            let Some(append) = entry.get().pending.try_extend(charge.wire_bytes as u64) else {
                break 'failed Some(Error::ValueOutOfRange.into());
            };
            let Some(next) = pending.checked_add(charge.wire_bytes) else {
                break 'failed Some(Error::ValueOutOfRange.into());
            };
            if let Err(error) = lanes.check(chunks) {
                break 'failed Some(Error::Chunks(error).into());
            }
            let (state, lane, pending, budget, buffers) = parts(&mut entry, data);
            // SAFETY: the unchanged owner is paired with its measured plan, and the
            // original occupied loan retains the lane with the exact admitted nodes.
            let boundary = unsafe { owner.publish(&demand, lane.reserve(chunks)) };
            budget.commit(charge, buffers);
            state.append(append, boundary);
            *pending = next;
            let active = append.len() != 0 || matches!(boundary, send::Boundary::End);
            data.schedule(&mut entry, active);
            effects.insert(conn::Effects::STREAMS);
            return admit::Outcome::Published;
        };
        // SAFETY: a plan, if present, was measured from this same unchanged owner.
        unsafe { owner.discard(plan) };
        effects.insert(conn::Effects::STREAMS);
        return admit::Outcome::Discarded(cause);
    };
    let owner = owner.into();
    match error {
        Some(error) => admit::Outcome::Failed { owner, error },
        None => admit::Outcome::Blocked { owner },
    }
}

type Parts<'a, 'd> = (
    &'a mut queue::Entry,
    pool::raw::Lane<'a, send::Buffer<'d>>,
    &'a mut usize,
    &'a mut budget::Budget,
    &'a mut outbound::BufferCache,
);

pub(in crate::conn::stream) fn parts<'a, 'd>(
    entry: &'a mut Slot<'_>,
    data: &'a mut queue::Data<'d>,
) -> Parts<'a, 'd> {
    // SAFETY: the occupied entry exclusively retains its original, identically indexed native lane.
    let lane = unsafe { depot::raw::Proof::new((&mut data.lanes, entry.index())) }.into();
    (
        entry.get_mut(),
        lane,
        &mut data.pending,
        &mut data.budget,
        &mut data.buffers,
    )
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
    let (entry, chunks, _, _, _) = parts(&mut sender.entry, sender.data);
    let mut cursor = queue::Cursor::default();
    let source = Prepared::at(
        &mut cursor,
        chunks,
        range,
        entry.base_offset.get() - entry.front as u64,
    );
    unsafe { source.write(id, out)? };
    Ok(true)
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
        let entry = occupied.state();
        let marked = match entry.phase() {
            queue::Phase::Open => false,
            queue::Phase::Marked => true,
            _ => continue,
        };
        let extent = entry.pending;
        let len = extent.len();
        let fin_only = marked && len == 0;
        let credit = entry
            .credit()
            .limit()
            .get()
            .saturating_sub(extent.start().get());
        let budget = if EARLY && unbound {
            u64::MAX
        } else {
            state.peer.budget(bytes)
        };
        let flow = credit.min(budget);
        if flow == 0 && !fin_only {
            if !EARLY {
                if budget == 0
                    && controls.len() < usize::from(capacity.controls.get())
                    && let Some(slot) = controls.vacancy()
                    && !slot.as_slice().iter().any(encode::Written::is_blocked)
                {
                    encode::blocked(control, &mut state.peer.data_credit, None, frames, slot)?;
                }
                if credit == 0
                    && (marked || len != 0)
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
        let before = frames.as_ref().len();
        let room = limit.saturating_sub(before.saturating_add(conn::STREAM_FRAME_OVERHEAD));
        let take = flow.min(room as u64) as usize;
        if take == 0 && !fin_only {
            break;
        }
        if !marked && len == 0 {
            continue;
        }
        let id = occupied.id();
        if fin_only {
            let offset = extent.start();
            let header = 2
                + usize::from(id.varint().encoded_len())
                + if offset == varint::VarInt::ZERO {
                    0
                } else {
                    usize::from(offset.encoded_len())
                };
            if header > limit.saturating_sub(before) {
                break;
            }
        }
        let sent = (take as u64).min(len);
        // SAFETY: sent was limited to this span's length.
        let (prefix, _) = unsafe { varint::raw::split(extent, sent) };
        let whole = sent == len;
        let fin = marked && whole;
        let boundary = if fin {
            send::Boundary::End
        } else {
            send::Boundary::More
        };
        let range = outbound::Range::new(prefix, boundary);
        let (entry, chunks, _, _, _) = parts(&mut occupied.entry, occupied.data);
        let source = Prepared::new(entry, chunks, range);
        // SAFETY: nonempty data leaves room for the maximum STREAM header.
        // An empty FIN passed the exact header check in this same packet.
        unsafe { source.write(id, frames) }.map_err(|error| transmit::Admission::Payload {
            error: error.into(),
            requested: limit,
        })?;
        bytes += sent;
        let head = (frames.as_ref().len() - before - sent as usize) as u8;
        let flags = head | (u8::from(whole) * FRAME_WHOLE) | (u8::from(fin) * FRAME_FIN);
        let [low, high] = (sent as u16).to_le_bytes();
        // SAFETY: the whole turn admits at most MAX_FRAMES_PER_PACKET four-byte selections.
        unsafe {
            *rows.get_unchecked_mut(count) = [row, flags, low, high].map(MaybeUninit::new);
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
