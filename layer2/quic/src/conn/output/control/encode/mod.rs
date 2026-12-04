use crate::conn::stream::state::transmit::queue;
use o3::base::num::bounded;
use o3::buffer::write::{self, Sink};
use o3::depot::{arena::slab::key::Generation, array};
use o3::{alloc, buffer};
use std::{mem::MaybeUninit, slice};

use crate::conn::output::{Count, delivery, transmit};
use crate::conn::wire::path;
use crate::wire::stream;
use crate::wire::{frame, varint};

use crate::conn::output::control;
use control::{
    journal::{State, storage},
    probe, revision,
};

pub(in crate::conn) mod raw;

mod parts;
use parts::Parts;

pub(in crate::conn) trait Transaction:
    Sink
    + AsRef<[u8]>
    + frame::raw::Writer<ExactError: Into<alloc::Error>>
    + Parts<Error: Into<alloc::Error>>
{
    type Count: buffer::raw::Length;

    /// # Safety
    /// Advance the initialized count only after writing that many bytes within
    /// the returned suffix of this same transaction.
    unsafe fn suffix(&mut self) -> (&mut Self::Count, &mut [MaybeUninit<u8>]);

    /// The original packet selection admits the initializer's exact suffix.
    unsafe fn initialize<I: buffer::raw::Initializer>(
        &mut self,
        source: I,
    ) -> Result<(), Self::ExactError> {
        let added = source.len();
        // SAFETY: the selected source fits this disjoint, unpublished suffix.
        let (len, suffix) = unsafe { self.suffix() };
        unsafe { source.initialize(slice::from_raw_parts_mut(suffix.as_mut_ptr(), added)) };
        *len = buffer::raw::Length::from_usize(buffer::raw::Length::into_usize(*len) + added);
        Ok(())
    }

    /// The original packet selection admits this padding suffix.
    unsafe fn fill_exact(&mut self, count: usize, byte: u8) -> Result<(), Self::ExactError> {
        // SAFETY: the packet issuer admitted this exact padding before publication.
        let (len, suffix) = unsafe { self.suffix() };
        unsafe { suffix.as_mut_ptr().cast::<u8>().write_bytes(byte, count) };
        *len = buffer::raw::Length::from_usize(buffer::raw::Length::into_usize(*len) + count);
        Ok(())
    }
}

impl<const TAG: usize, T> Transaction for write::raw::Spare<'_, TAG, T> {
    type Count = u32;

    unsafe fn suffix(&mut self) -> (&mut Self::Count, &mut [MaybeUninit<u8>]) {
        // SAFETY: the caller retains this packet's exclusive suffix and initialized count.
        unsafe { self.spare_parts() }
    }
}

impl Transaction for write::raw::Slice<'_> {
    type Count = usize;

    unsafe fn suffix(&mut self) -> (&mut Self::Count, &mut [MaybeUninit<u8>]) {
        // SAFETY: the caller retains this slice's exclusive suffix and initialized count.
        unsafe { self.spare_parts() }
    }
}

/// The original selected control, successfully encoded in this packet.
pub(in crate::conn) struct Written {
    kind: u8,
    handle: revision::Key,
    state: State,
    sent: raw::Sent,
}

impl Written {
    pub(in crate::conn) const fn sent(&self) -> raw::Sent {
        self.sent
    }
    pub(in crate::conn) const fn kind(&self) -> u8 {
        self.kind
    }
    pub(in crate::conn) const fn handle(&self) -> revision::Key {
        self.handle
    }
    pub(in crate::conn) const fn state(&self) -> State {
        self.state
    }
}

const _: () = assert!(std::mem::size_of::<Written>() == 32);

fn kind(record: &delivery::Control) -> u8 {
    match record {
        delivery::Control::HandshakeDone => frame::TYPE_HANDSHAKE_DONE,
        delivery::Control::NewConnectionId(_) => frame::TYPE_NEW_CONNECTION_ID,
        delivery::Control::RetireConnectionId(_) => frame::TYPE_RETIRE_CONNECTION_ID,
        delivery::Control::StopSending(..) => frame::TYPE_STOP_SENDING,
        delivery::Control::ResetStream(..) => frame::TYPE_RESET_STREAM,
        delivery::Control::MaxData(_) => frame::TYPE_MAX_DATA,
        delivery::Control::MaxStreamData(..) => frame::TYPE_MAX_STREAM_DATA,
        delivery::Control::MaxStreams(..) => frame::TYPE_MAX_STREAMS_BIDI,
        delivery::Control::PathResponse(_) => frame::TYPE_PATH_RESPONSE,
        delivery::Control::PathChallenge(_) | delivery::Control::PathValidation(_) => {
            frame::TYPE_PATH_CHALLENGE
        }
        delivery::Control::DataBlocked(_) => frame::TYPE_DATA_BLOCKED,
        delivery::Control::StreamDataBlocked(..) => frame::TYPE_STREAM_DATA_BLOCKED,
    }
}

pub(in crate::conn::output::control) fn write<W: Transaction, const N: usize>(
    probes: &probe::State,
    handle: revision::Key,
    record: &delivery::Control,
    state: State,
    path: &path::State,
    out: &mut W,
    limit: usize,
    vacant: array::Vacant<'_, Written, N>,
) -> Result<bool, transmit::Admission> {
    let room = limit.saturating_sub(out.as_ref().len());
    let Some(sent) =
        append(probes, record, path, out, room).map_err(|error| transmit::Admission::Payload {
            error: error.into(),
            requested: limit,
        })?
    else {
        return Ok(false);
    };
    vacant.insert(Written {
        kind: kind(record),
        handle,
        state,
        sent,
    });
    Ok(true)
}

fn append<W: Parts>(
    probes: &probe::State,
    record: &delivery::Control,
    path: &path::State,
    out: &mut W,
    room: usize,
) -> Result<Option<raw::Sent>, W::Error> {
    let mut sent = raw::Sent::None;
    let written = match record {
        delivery::Control::HandshakeDone => {
            if let Some(token) = path.origin.issued() {
                let Some(len) = varint::VarInt::from_usize(token.len()) else {
                    return Ok(None);
                };
                out.parts(
                    [
                        &[frame::TYPE_HANDSHAKE_DONE, frame::TYPE_NEW_TOKEN],
                        len.pack().as_ref(),
                        token,
                    ],
                    room,
                )?
            } else {
                out.parts([&[frame::TYPE_HANDSHAKE_DONE]], room)?
            }
        }
        delivery::Control::NewConnectionId(record) => {
            let Some((found, cid, token)) = path.local.identity(record.key()) else {
                return Ok(None);
            };
            if record.sequence() != found || cid.is_empty() {
                return Ok(None);
            }
            sent = raw::Sent::Local(record.key().slot_index());
            out.parts(
                [
                    &[frame::TYPE_NEW_CONNECTION_ID],
                    record.sequence().pack().as_ref(),
                    record.retire().pack().as_ref(),
                    &[cid.length().get()],
                    cid.into_slice(),
                    &token,
                ],
                room,
            )?
        }
        delivery::Control::RetireConnectionId(seq) => out.parts(
            [&[frame::TYPE_RETIRE_CONNECTION_ID], seq.pack().as_ref()],
            room,
        )?,
        delivery::Control::StopSending(id, code) => out.parts(
            [
                &[frame::TYPE_STOP_SENDING],
                id.varint().pack().as_ref(),
                code.as_varint().pack().as_ref(),
            ],
            room,
        )?,
        delivery::Control::ResetStream(id, code, final_) => out.parts(
            [
                &[frame::TYPE_RESET_STREAM],
                id.varint().pack().as_ref(),
                code.as_varint().pack().as_ref(),
                final_.pack().as_ref(),
            ],
            room,
        )?,
        delivery::Control::MaxData(max) => {
            out.parts([&[frame::TYPE_MAX_DATA], max.pack().as_ref()], room)?
        }
        delivery::Control::MaxStreamData(id, _, max) => out.parts(
            [
                &[frame::TYPE_MAX_STREAM_DATA],
                id.varint().pack().as_ref(),
                max.pack().as_ref(),
            ],
            room,
        )?,
        delivery::Control::MaxStreams(dir, max) => out.parts(
            [
                &[match dir {
                    stream::Direction::Bidi => frame::TYPE_MAX_STREAMS_BIDI,
                    stream::Direction::Uni => frame::TYPE_MAX_STREAMS_UNI,
                }],
                varint::VarInt::from(*max).pack().as_ref(),
            ],
            room,
        )?,
        delivery::Control::PathResponse(key) => {
            let Some((index, entry)) = probes
                .response_controls
                .ready()
                .iter()
                .enumerate()
                .find(|(_, entry)| entry.key == *key)
            else {
                return Ok(None);
            };
            sent = raw::Sent::Response(probe::Position(index as u8));
            out.parts([&[frame::TYPE_PATH_RESPONSE], &entry.data], room)?
        }
        delivery::Control::PathChallenge(key) | delivery::Control::PathValidation(key) => {
            let Some((index, entry)) = probes
                .challenges
                .ready()
                .iter()
                .enumerate()
                .find(|(_, entry)| entry.key == *key)
            else {
                return Ok(None);
            };
            sent = raw::Sent::Challenge(probe::Position(index as u8));
            out.parts([&[frame::TYPE_PATH_CHALLENGE], &entry.data], room)?
        }
        delivery::Control::DataBlocked(value) => {
            out.parts([&[frame::TYPE_DATA_BLOCKED], value.pack().as_ref()], room)?
        }
        delivery::Control::StreamDataBlocked(id, value) => out.parts(
            [
                &[frame::TYPE_STREAM_DATA_BLOCKED],
                id.varint().pack().as_ref(),
                value.pack().as_ref(),
            ],
            room,
        )?,
    };
    Ok(written.then_some(sent))
}

pub(in crate::conn::output) fn fit<const MASK: u16, const ONLY: bool>(
    pending: &control::State,
    path: &path::State,
    route: path::OutputRoute,
    limit: usize,
) -> Option<bool> {
    if ONLY && pending.storage.bits != MASK {
        return None;
    }
    let mut bits = pending.storage.ready_bits & MASK;
    while bits != 0 {
        let bit = 1 << bits.trailing_zeros();
        bits &= !bit;
        let lane = control::Lane::from_bit(bit)?;
        let mut next = lane.bind(&pending.storage.ready).last();
        while let Some(index) = next {
            // SAFETY: the selected ready head and every successor belong to
            // this unchanged Pending; the shared loan prevents row reuse.
            let (_, slot) = unsafe { storage::raw::entry(&pending.storage, index) };
            next = slot.hook.prev_index();
            if path_for(&pending.probe, &slot.record) != route.path() {
                continue;
            }
            let mut length = bounded::Usize::<{ usize::MAX }>::ZERO;
            let encoded = append(&pending.probe, &slot.record, path, &mut length, usize::MAX);
            return Some(
                matches!(encoded, Ok(Some(_))) && length.get() != 0 && length.get() <= limit,
            );
        }
    }
    None
}

pub(in crate::conn::output) fn ready<
    const MASK: u16,
    const ONLY: bool,
    W: Transaction,
    const N: usize,
>(
    pending: &control::State,
    controls: &mut array::Vec<Written, N>,
    records: Count,
    path: &path::State,
    route: path::OutputRoute,
    out: &mut W,
    limit: usize,
    elicit: &mut bool,
) -> Result<bool, transmit::Admission> {
    if ONLY && pending.storage.bits != MASK {
        return Ok(false);
    }
    let mut found = false;
    let mut bits = pending.storage.ready_bits & MASK;
    while bits != 0 {
        let bit = 1 << bits.trailing_zeros();
        bits &= !bit;
        let Some(lane) = control::Lane::from_bit(bit) else {
            break;
        };
        let mut next = lane.bind(&pending.storage.ready).last();
        while let Some(index) = next {
            if controls.len() >= usize::from(records.get()) {
                return Ok(found);
            }
            let Some(vacant) = controls.vacancy() else {
                return Ok(found);
            };
            // SAFETY: this original Pending remains shared and its ready
            // chain is followed in the original last-to-previous order.
            let (handle, slot) = unsafe { storage::raw::entry(&pending.storage, index) };
            next = slot.hook.prev_index();
            if path_for(&pending.probe, &slot.record) != route.path() {
                continue;
            }
            found = true;
            let written = write(
                &pending.probe,
                handle,
                &slot.record,
                State::Ready,
                path,
                out,
                limit,
                vacant,
            )?;
            if !written {
                return Ok(found);
            }
            *elicit = true;
        }
    }
    Ok(found)
}

pub(in crate::conn::output) fn probes<W: Transaction, const N: usize>(
    pending: &control::State,
    controls: &mut array::Vec<Written, N>,
    path: &path::State,
    out: &mut W,
    limit: usize,
    elicit: &mut bool,
) -> Result<(), transmit::Admission> {
    let flight = &pending.storage.flight;
    let round = flight.round;
    let mut next = flight.cursor;
    while let Some(index) = next {
        let Some(vacant) = controls.vacancy() else {
            break;
        };
        // SAFETY: only the private PTO emitter consumes this unchanged
        // cursor, into its initially empty control array, once to END.
        let (handle, slot) = unsafe { storage::raw::entry(&pending.storage, index) };
        next = slot.hook.next_index();
        let storage::Status::InFlight {
            probe_round: prior,
            carriers,
        } = slot.status
        else {
            continue;
        };
        if prior == round
            || matches!(
                slot.record,
                delivery::Control::PathValidation(_) | delivery::Control::PathResponse(_)
            )
        {
            continue;
        }
        let Some(carriers) = carriers.checked_add(1) else {
            continue;
        };
        let written = write(
            &pending.probe,
            handle,
            &slot.record,
            State::Probe { carriers, round },
            path,
            out,
            limit,
            vacant,
        )?;
        if !written {
            break;
        }
        *elicit = true;
    }
    Ok(())
}

fn path_for(probes: &probe::State, record: &delivery::Control) -> Option<path::Key> {
    match record {
        delivery::Control::PathChallenge(key) | delivery::Control::PathValidation(key) => probes
            .challenges
            .iter()
            .find(|item| item.key == *key)
            .and_then(|item| item.path),
        delivery::Control::PathResponse(key) => probes
            .response_controls
            .iter()
            .find(|response| response.key == *key)
            .and_then(|response| response.path),
        _ => None,
    }
}

pub(in crate::conn) fn blocked<K, W: Transaction, const N: usize>(
    pending: &mut control::State,
    credit: &mut queue::Credit<K>,
    record: delivery::Control,
    path: &path::State,
    frames: &mut W,
    limit: usize,
    vacancy: array::Vacant<'_, Written, N>,
) -> Result<bool, transmit::Admission> {
    let handle = if let Some(key) = credit.blocked {
        let Some(slot) = pending.storage.entry(Some(key)) else {
            return Ok(false);
        };
        match slot.status {
            storage::Status::Queued => revision::Key::new(key.inner(), slot.revision),
            storage::Status::InFlight { .. } => return Ok(false),
        }
    } else {
        let owner = pending.storage.try_insert(record)?;
        credit.blocked = Some(owner);
        revision::Key::new(owner.inner(), Generation::MIN)
    };
    write(
        &pending.probe,
        handle,
        &record,
        State::Ready,
        path,
        frames,
        limit,
        vacancy,
    )
}
