use crate::conn::stream::state::transmit::queue;
use o3::base::num::bounded;
use o3::buffer::write::{self, Sink};
use o3::depot::{arena::slab::key::Generation, array};
use o3::{alloc, buffer};
use std::{convert::Infallible, mem::MaybeUninit, slice};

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
    Sink + AsRef<[u8]> + frame::raw::Writer<ExactError: Into<alloc::Error>> + Parts<Error = Infallible>
{
    type Count: buffer::raw::Length;

    fn remaining(&self) -> usize;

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

    fn remaining(&self) -> usize {
        write::raw::Spare::remaining(self)
    }

    unsafe fn suffix(&mut self) -> (&mut Self::Count, &mut [MaybeUninit<u8>]) {
        // SAFETY: the caller retains this packet's exclusive suffix and initialized count.
        unsafe { self.spare_parts() }
    }
}

impl Transaction for write::raw::Slice<'_> {
    type Count = usize;

    fn remaining(&self) -> usize {
        write::raw::Slice::remaining(self)
    }

    unsafe fn suffix(&mut self) -> (&mut Self::Count, &mut [MaybeUninit<u8>]) {
        // SAFETY: the caller retains this slice's exclusive suffix and initialized count.
        unsafe { self.spare_parts() }
    }
}

/// The original selected control, successfully encoded in this packet.
pub(in crate::conn) struct Written {
    handle: revision::Key,
    state: State,
    sent: raw::Sent,
}

impl Written {
    pub(in crate::conn::output) fn into_parts(self) -> (revision::Key, State, raw::Sent) {
        (self.handle, self.state, self.sent)
    }

    pub(in crate::conn::output) fn is_done(&self) -> bool {
        matches!(self.sent, raw::Sent::Handshake)
    }

    pub(in crate::conn::output) fn is_path(&self) -> bool {
        matches!(self.sent, raw::Sent::Challenge(_) | raw::Sent::Response(_))
    }

    /// This packet already reports the connection's flow-control limit.
    pub(in crate::conn) fn is_blocked(&self) -> bool {
        matches!(self.sent, raw::Sent::DataBlocked)
    }
}

const _: () = assert!(std::mem::size_of::<Written>() == 32);

enum Emission {
    OtherPath,
    Unavailable,
    Encoded(raw::Sent),
}

fn emit<const ROUTED: bool, W: Transaction>(
    probes: &probe::State,
    record: &delivery::Control,
    path: &path::State,
    route: Option<path::Key>,
    out: &mut W,
) -> Emission {
    let room = out.remaining();
    let Ok(sent) = append::<ROUTED, W>(probes, record, path, route, out, room);
    sent
}

fn append<const ROUTED: bool, W: Parts>(
    probes: &probe::State,
    record: &delivery::Control,
    path: &path::State,
    route: Option<path::Key>,
    out: &mut W,
    room: usize,
) -> Result<Emission, W::Error> {
    let mut sent = raw::Sent::None;
    let written = match record {
        delivery::Control::PathResponse(key) => {
            return path_frame::<ROUTED, true, _, _, _>(
                probes.response_controls.ready(),
                *key,
                route,
                out,
                room,
            );
        }
        delivery::Control::PathChallenge(key) | delivery::Control::PathValidation(key) => {
            return path_frame::<ROUTED, false, _, _, _>(
                probes.challenges.ready(),
                *key,
                route,
                out,
                room,
            );
        }
        _ if ROUTED && route.is_some() => return Ok(Emission::OtherPath),
        delivery::Control::HandshakeDone => {
            sent = raw::Sent::Handshake;
            if let Some(token) = path.origin.issued() {
                let Some(len) = varint::VarInt::from_usize(token.len()) else {
                    return Ok(Emission::Unavailable);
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
                return Ok(Emission::Unavailable);
            };
            if record.sequence() != found || cid.is_empty() {
                return Ok(Emission::Unavailable);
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
        delivery::Control::DataBlocked(value) => return blocked_frame(None, *value, out, room),
        delivery::Control::StreamDataBlocked(id, value) => {
            return blocked_frame(Some(*id), *value, out, room);
        }
    };
    Ok(if written {
        Emission::Encoded(sent)
    } else {
        Emission::Unavailable
    })
}

fn path_frame<const ROUTED: bool, const RESPONSE: bool, K, S, W: Parts>(
    ready: &[probe::Entry<K, S>],
    key: probe::Key,
    route: Option<path::Key>,
    out: &mut W,
    room: usize,
) -> Result<Emission, W::Error> {
    let found = ready.iter().enumerate().find(|row| row.1.key == key);
    if ROUTED && found.and_then(|row| row.1.path) != route {
        return Ok(Emission::OtherPath);
    }
    let Some((index, entry)) = found else {
        return Ok(Emission::Unavailable);
    };
    let position = probe::Position(index as u8);
    let (kind, sent) = if RESPONSE {
        (frame::TYPE_PATH_RESPONSE, raw::Sent::Response(position))
    } else {
        (frame::TYPE_PATH_CHALLENGE, raw::Sent::Challenge(position))
    };
    Ok(if out.parts([&[kind], &entry.data], room)? {
        Emission::Encoded(sent)
    } else {
        Emission::Unavailable
    })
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
            let mut length = bounded::Usize::<{ usize::MAX }>::ZERO;
            match append::<true, _>(
                &pending.probe,
                &slot.record,
                path,
                route.path(),
                &mut length,
                usize::MAX,
            ) {
                Ok(Emission::OtherPath) => continue,
                Ok(Emission::Encoded(_)) => return Some(length.get() <= limit),
                Ok(Emission::Unavailable) | Err(_) => return Some(false),
            }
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
    elicit: &mut bool,
) -> bool {
    if ONLY && pending.storage.bits != MASK {
        return false;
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
                return found;
            }
            let Some(vacant) = controls.vacancy() else {
                return found;
            };
            // SAFETY: this original Pending remains shared and its ready
            // chain is followed in the original last-to-previous order.
            let (handle, slot) = unsafe { storage::raw::entry(&pending.storage, index) };
            next = slot.hook.prev_index();
            match emit::<true, _>(&pending.probe, &slot.record, path, route.path(), out) {
                Emission::OtherPath => continue,
                Emission::Unavailable => return true,
                Emission::Encoded(sent) => {
                    vacant.insert(Written {
                        handle,
                        state: State::Ready,
                        sent,
                    });
                    found = true;
                    *elicit = true;
                }
            }
        }
    }
    found
}

pub(in crate::conn::output) fn probes<W: Transaction, const N: usize>(
    pending: &control::State,
    controls: &mut array::Vec<Written, N>,
    path: &path::State,
    out: &mut W,
    elicit: &mut bool,
) {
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
        let Emission::Encoded(sent) =
            emit::<false, _>(&pending.probe, &slot.record, path, None, out)
        else {
            break;
        };
        vacant.insert(Written {
            handle,
            state: State::Probe { carriers, round },
            sent,
        });
        *elicit = true;
    }
}

fn blocked_frame<W: Parts>(
    id: Option<stream::Id>,
    value: varint::VarInt,
    out: &mut W,
    room: usize,
) -> Result<Emission, W::Error> {
    let value = value.pack();
    let (written, sent) = match id {
        Some(id) => (
            out.parts(
                [
                    &[frame::TYPE_STREAM_DATA_BLOCKED],
                    id.varint().pack().as_ref(),
                    value.as_ref(),
                ],
                room,
            )?,
            raw::Sent::None,
        ),
        None => (
            out.parts([&[frame::TYPE_DATA_BLOCKED], value.as_ref()], room)?,
            raw::Sent::DataBlocked,
        ),
    };
    Ok(if written {
        Emission::Encoded(sent)
    } else {
        Emission::Unavailable
    })
}

pub(in crate::conn) fn blocked<K, W: Transaction, const N: usize>(
    pending: &mut control::State,
    credit: &mut queue::Credit<K>,
    id: Option<stream::Id>,
    frames: &mut W,
    vacancy: array::Vacant<'_, Written, N>,
) -> Result<(), transmit::Admission> {
    let value = credit.limit();
    let handle = if let Some(key) = credit.blocked {
        let Some(slot) = pending.storage.entry(Some(key)) else {
            return Ok(());
        };
        match slot.status {
            storage::Status::Queued => revision::Key::new(key.inner(), slot.revision),
            storage::Status::InFlight { .. } => return Ok(()),
        }
    } else {
        let record = match id {
            Some(id) => delivery::Control::StreamDataBlocked(id, value),
            None => delivery::Control::DataBlocked(value),
        };
        let owner = pending.storage.try_insert(record)?;
        credit.blocked = Some(owner);
        revision::Key::new(owner.inner(), Generation::MIN)
    };
    let Ok(Emission::Encoded(sent)) = blocked_frame(id, value, frames, frames.remaining()) else {
        return Ok(());
    };
    vacancy.insert(Written {
        handle,
        state: State::Ready,
        sent,
    });
    Ok(())
}
