use crate::conn::stream::state::transmit::queue;
use o3::buffer::write::{Sink, consume::Error};
use o3::depot::{arena::slab::key::Generation, array};
use std::ops::ControlFlow;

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

impl Emission {
    fn from_write(write: Result<(), Error>, sent: raw::Sent) -> Self {
        match write {
            Ok(()) => Self::Encoded(sent),
            Err(_) => Self::Unavailable,
        }
    }
}

struct Room(usize);

impl Sink for Room {
    type Error = Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        Error::check(bytes.len(), self.0)?;
        self.0 -= bytes.len();
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Self::Error> {
        let mut room = Self(self.0);
        for part in parts {
            room.write_slice(part)?;
        }
        *self = room;
        Ok(())
    }
}

fn append<const ROUTED: bool, W: Sink<Error = Error>>(
    probes: &probe::State,
    record: &delivery::Control,
    path: &path::State,
    route: Option<path::Key>,
    out: &mut W,
) -> Emission {
    let mut sent = raw::Sent::None;
    let written = match record {
        delivery::Control::PathResponse(key) => {
            return path_frame::<ROUTED, true, _, _, _>(
                probes.response_controls.ready(),
                *key,
                route,
                out,
            );
        }
        delivery::Control::PathChallenge(key) | delivery::Control::PathValidation(key) => {
            return path_frame::<ROUTED, false, _, _, _>(
                probes.challenges.ready(),
                *key,
                route,
                out,
            );
        }
        _ if ROUTED && route.is_some() => return Emission::OtherPath,
        delivery::Control::HandshakeDone => {
            sent = raw::Sent::Handshake;
            if let Some(token) = path.origin.issued() {
                let Some(len) = varint::VarInt::from_usize(token.len()) else {
                    return Emission::Unavailable;
                };
                out.write_slices([
                    &[frame::TYPE_HANDSHAKE_DONE, frame::TYPE_NEW_TOKEN],
                    len.pack().as_ref(),
                    token,
                ])
            } else {
                out.write_byte(frame::TYPE_HANDSHAKE_DONE)
            }
        }
        delivery::Control::NewConnectionId(record) => {
            let Some((found, cid, token)) = path.local.identity(record.key()) else {
                return Emission::Unavailable;
            };
            if record.sequence() != found || cid.is_empty() {
                return Emission::Unavailable;
            }
            sent = raw::Sent::Local(record.key().slot_index());
            out.write_slices([
                &[frame::TYPE_NEW_CONNECTION_ID],
                record.sequence().pack().as_ref(),
                record.retire().pack().as_ref(),
                &[cid.length().get()],
                cid.into_slice(),
                &token,
            ])
        }
        delivery::Control::RetireConnectionId(seq) => {
            out.write_slices([&[frame::TYPE_RETIRE_CONNECTION_ID], seq.pack().as_ref()])
        }
        delivery::Control::StopSending(id, code) => out.write_slices([
            &[frame::TYPE_STOP_SENDING],
            id.varint().pack().as_ref(),
            code.as_varint().pack().as_ref(),
        ]),
        delivery::Control::ResetStream(id, code, final_) => out.write_slices([
            &[frame::TYPE_RESET_STREAM],
            id.varint().pack().as_ref(),
            code.as_varint().pack().as_ref(),
            final_.pack().as_ref(),
        ]),
        delivery::Control::MaxData(max) => {
            out.write_slices([&[frame::TYPE_MAX_DATA], max.pack().as_ref()])
        }
        delivery::Control::MaxStreamData(id, _, max) => out.write_slices([
            &[frame::TYPE_MAX_STREAM_DATA],
            id.varint().pack().as_ref(),
            max.pack().as_ref(),
        ]),
        delivery::Control::MaxStreams(dir, max) => out.write_slices([
            &[match dir {
                stream::Direction::Bidi => frame::TYPE_MAX_STREAMS_BIDI,
                stream::Direction::Uni => frame::TYPE_MAX_STREAMS_UNI,
            }],
            varint::VarInt::from(*max).pack().as_ref(),
        ]),
        delivery::Control::DataBlocked(value) => return blocked_frame(None, *value, out),
        delivery::Control::StreamDataBlocked(id, value) => {
            return blocked_frame(Some(*id), *value, out);
        }
    };
    Emission::from_write(written, sent)
}

fn path_frame<const ROUTED: bool, const RESPONSE: bool, K, S, W: Sink<Error = Error>>(
    ready: &[probe::Entry<K, S>],
    key: probe::Key,
    route: Option<path::Key>,
    out: &mut W,
) -> Emission {
    let found = ready.iter().enumerate().find(|row| row.1.key == key);
    if ROUTED && found.and_then(|row| row.1.path) != route {
        return Emission::OtherPath;
    }
    let Some((index, entry)) = found else {
        return Emission::Unavailable;
    };
    let position = probe::Position(index as u8);
    let (kind, sent) = if RESPONSE {
        (frame::TYPE_PATH_RESPONSE, raw::Sent::Response(position))
    } else {
        (frame::TYPE_PATH_CHALLENGE, raw::Sent::Challenge(position))
    };
    Emission::from_write(out.write_slices([&[kind], &entry.data]), sent)
}

pub(in crate::conn::output) fn fit<const MASK: u16, const ONLY: bool>(
    pending: &control::State,
    path: &path::State,
    route: path::OutputRoute,
    limit: usize,
) -> Option<bool> {
    for (_, slot) in raw::ready::<MASK, ONLY>(&pending.storage) {
        match append::<true, _>(
            &pending.probe,
            &slot.record,
            path,
            route.path(),
            &mut Room(limit),
        ) {
            Emission::OtherPath => continue,
            Emission::Encoded(_) => return Some(true),
            Emission::Unavailable => return Some(false),
        }
    }
    None
}

pub(in crate::conn::output) fn ready<
    const MASK: u16,
    const ONLY: bool,
    W: raw::Transaction,
    const N: usize,
>(
    pending: &control::State,
    controls: &mut array::Vec<Written, N>,
    records: Count,
    path: &path::State,
    route: path::OutputRoute,
    out: &mut W,
    elicit: &mut bool,
) -> ControlFlow<()> {
    let mut priority = ControlFlow::Continue(());
    let mut rows = raw::ready::<MASK, ONLY>(&pending.storage);
    while controls.len() < usize::from(records.get())
        && let Some(vacant) = controls.vacancy()
        && let Some((handle, slot)) = rows.next()
    {
        match append::<true, _>(&pending.probe, &slot.record, path, route.path(), out) {
            Emission::OtherPath => continue,
            Emission::Unavailable => return ControlFlow::Break(()),
            Emission::Encoded(sent) => {
                vacant.insert(Written {
                    handle,
                    state: State::Ready,
                    sent,
                });
                priority = ControlFlow::Break(());
                *elicit = true;
            }
        }
    }
    priority
}

pub(in crate::conn::output) fn probes<W: raw::Transaction, const N: usize>(
    pending: &control::State,
    controls: &mut array::Vec<Written, N>,
    path: &path::State,
    out: &mut W,
    elicit: &mut bool,
) {
    let round = pending.storage.flight.round;
    let mut rows = raw::flight(&pending.storage);
    while let Some(vacant) = controls.vacancy()
        && let Some((handle, slot)) = rows.next()
    {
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
            append::<false, _>(&pending.probe, &slot.record, path, None, out)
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

fn blocked_frame<W: Sink<Error = Error>>(
    id: Option<stream::Id>,
    value: varint::VarInt,
    out: &mut W,
) -> Emission {
    let value = value.pack();
    let (written, sent) = match id {
        Some(id) => (
            out.write_slices([
                &[frame::TYPE_STREAM_DATA_BLOCKED],
                id.varint().pack().as_ref(),
                value.as_ref(),
            ]),
            raw::Sent::None,
        ),
        None => (
            out.write_slices([&[frame::TYPE_DATA_BLOCKED], value.as_ref()]),
            raw::Sent::DataBlocked,
        ),
    };
    Emission::from_write(written, sent)
}

pub(in crate::conn) fn blocked<K, W: raw::Transaction, const N: usize>(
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
    let Emission::Encoded(sent) = blocked_frame(id, value, frames) else {
        return Ok(());
    };
    vacancy.insert(Written {
        handle,
        state: State::Ready,
        sent,
    });
    Ok(())
}
