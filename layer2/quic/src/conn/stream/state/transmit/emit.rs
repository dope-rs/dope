use crate::conn::output::{
    control, journals,
    transmit::{self, packet::records::Frames},
};
use crate::{conn, stream, wire};
use conn::stream::{
    Error,
    state::{
        self, Access,
        resident::sides::Claim,
        streams,
        transmit::{FRAME_FIN, FRAME_WHOLE, log, queue},
    },
};
use queue::{Target, budget};
use wire::{frame, varint};

use conn::output::control::encode;
use conn::stream::state::transmit::State;
use o3::{
    buffer::{
        self,
        write::{self, Sink as _, consume},
    },
    mem::slot,
};
use std::{mem::MaybeUninit, num::NonZero};
use stream::{
    Recv,
    send::{self, admit},
};

pub(in crate::conn) fn submit<
    'd,
    const EXACT_FIRST: bool,
    const CHECK_DIR: bool,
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
    W: send::Batch<'d>,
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
        if let Err(error) = Access::Send.validate::<CHECK_DIR>(
            stream,
            &state.local_initiated,
            &state.peer_initiated,
            ready,
        ) {
            break 'failed Some(error.into());
        }
        let map = &mut state.transmit.map;
        let mut storage = MaybeUninit::uninit();
        let demand;
        let (cause, plan) = 'admit: {
            if state.closed.is_send_done(id, local) {
                break 'admit (admit::Cause::PeerRetired, None);
            }
            demand = match owner.demand(slot::Vacant::new(&mut storage)) {
                Ok(demand) => demand,
                Err(error) => break 'failed Some(Error::Demand(error.into()).into()),
            };
            let charge = demand.charge;
            let registry = registry.or_else(|table| target.select(table));
            if let Err(denied) = map.data().budget.check(charge) {
                if let Ok(registry) = registry
                    && let Some(cause) = target.terminal(map.core(), registry, stream.is_local())
                {
                    break 'admit (cause, Some(&*demand));
                }
                match denied {
                    budget::Denied::Blocked => {
                        map.data_mut().budget.block();
                        break 'failed None;
                    }
                    budget::Denied::TooLarge => break 'failed Some(Error::ValueOutOfRange.into()),
                }
            }
            let mut entry = match registry.and_then(|row| {
                queue::bind::<T, false>(map, row.claim(id), id, stream, params).map_err(Into::into)
            }) {
                Ok(Some(entry)) => entry,
                Ok(None) => break 'admit (admit::Cause::Retired, Some(&*demand)),
                Err(error) => break 'failed Some(error.into()),
            };
            if let Err(cause) = entry.state().open() {
                break 'admit (cause, Some(&*demand));
            }
            let Some((append, next)) = entry.try_extend(charge.wire_bytes) else {
                break 'failed Some(Error::ValueOutOfRange.into());
            };
            let (state, lane, pending, budget, buffers) = entry.parts();
            let nodes = match lane.try_reserve(demand.chunks) {
                Ok(nodes) => nodes,
                Err(error) => break 'failed Some(Error::Chunks(error).into()),
            };
            let boundary = W::publish(send::Grant::new(owner, &demand, nodes));
            budget.commit(charge, buffers);
            state.append(append, boundary);
            *pending = next;
            let active = append.len() != 0 || matches!(boundary, send::Boundary::End);
            entry.schedule(active);
            effects.insert(conn::Effects::STREAMS);
            return admit::Outcome::Published;
        };
        W::discard(send::Discard::new(owner, plan));
        effects.insert(conn::Effects::STREAMS);
        return admit::Outcome::Discarded(cause);
    };
    let owner = owner.into();
    match error {
        Some(error) => admit::Outcome::Failed { owner, error },
        None => admit::Outcome::Blocked { owner },
    }
}

pub(super) fn write<const REPLAY: bool, L: buffer::raw::Length>(
    mut sender: queue::Occupied<'_, '_>,
    start: varint::VarInt,
    bytes: u16,
    boundary: send::Boundary,
    out: &mut write::raw::Slice<'_, &mut L, L>,
) -> Result<(), consume::Error> {
    let mut ty = frame::TYPE_STREAM_BASE | frame::STREAM_FLAG_LEN;
    if matches!(boundary, send::Boundary::End) {
        ty |= frame::STREAM_FLAG_FIN;
    }
    let offset = if start == varint::VarInt::ZERO {
        Default::default()
    } else {
        ty |= frame::STREAM_FLAG_OFF;
        start.pack()
    };
    let kind = [ty];
    let id = sender.id().varint().pack();
    let len = varint::VarInt::from_u16(bytes).pack();
    let parts = [kind.as_slice(), id.as_ref(), offset.as_ref(), len.as_ref()];
    let Some(count) = NonZero::new(usize::from(bytes)) else {
        return out.write_slices(parts);
    };
    let (entry, mut lane, _, _, _) = sender.parts();
    let skip = start.get() - entry.head_offset();
    let spans = if REPLAY {
        lane.replay(skip)
    } else {
        lane.seek(skip)
    };
    let Some(spans) = spans else {
        return Err(consume::Error::empty(count));
    };
    spans.try_write(out, parts, count)
}

pub(super) fn select<const EARLY: bool, L: buffer::raw::Length, const C: usize, const S: usize>(
    state: &mut State<'_>,
    control: &mut control::State,
    unbound: bool,
    packet: &mut Frames<'_, C, S>,
    slots: usize,
    capacity: journals::Demand,
    frames: &mut write::raw::Slice<'_, &mut L, L>,
) -> Result<u64, transmit::Admission> {
    let limit = frames.len() + frames.remaining();
    log::retry(
        state,
        &mut packet.streams,
        frames,
        usize::from(capacity.streams.get()),
    );
    let retries = packet.streams.len();
    let slots = slots - retries;
    let controls = &mut packet.controls;
    let mut rows = write::Reserved::from(&mut *packet.selected).into_staged();
    let pending = &state.scratch_pending;
    let mut index = usize::from(state.map.data().schedule.start);
    let mut left = pending.len();
    let room = usize::from(capacity.streams.get())
        .saturating_sub(retries)
        .min(rows.capacity() / 4);
    let mut bytes = 0;
    loop {
        let count = rows.len() / 4;
        if left == 0 {
            if count == 0 {
                state.map.data_mut().schedule.consumed = true;
            }
            break;
        }
        let Some(handle) = pending.get(index) else {
            index = 0;
            continue;
        };
        if count >= room || controls.len() + count == slots {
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
        let before = frames.len();
        let room = limit.saturating_sub(before.saturating_add(conn::STREAM_FRAME_OVERHEAD));
        let take = flow.min(room as u64);
        if take == 0 && !fin_only {
            break;
        }
        if !marked && len == 0 {
            continue;
        }
        let sent = take.min(len);
        let whole = sent == len;
        let fin = marked && whole;
        let boundary = if fin {
            send::Boundary::End
        } else {
            send::Boundary::More
        };
        let count = sent as u16;
        if write::<false, _>(occupied, extent.start(), count, boundary, frames).is_err() {
            break;
        }
        bytes += sent;
        let head = (frames.len() - before - sent as usize) as u8;
        let flags = head | (u8::from(whole) * FRAME_WHOLE) | (u8::from(fin) * FRAME_FIN);
        let [low, high] = count.to_le_bytes();
        if rows.write_slice(&[row, flags, low, high]).is_err() {
            unreachable!("selection")
        }
        if EARLY && limit.saturating_sub(frames.len()) <= conn::STREAM_FRAME_OVERHEAD {
            break;
        }
    }
    rows.commit();
    Ok(bytes)
}
