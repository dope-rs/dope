use crate::conn::stream::state::transmit::queue;
use o3::buffer::write::{self, Commit, Sink, SpareExt, consume::Error};
use o3::depot::{arena::slab::key::Generation, array};
use std::ops::ControlFlow;

use crate::conn::output::{Count, delivery, transmit};
use crate::conn::wire::path::{self, setup::NewToken};
use crate::runtime::mux::router::routing::issuer;
use crate::security::secrets::Address;
use crate::wire::stream;
use crate::wire::{frame, varint};

use crate::conn::output::control;
use control::{
    journal::{State, storage},
    probe, revision,
};

mod sent;

pub(in crate::conn::output) use sent::Sent;

/// The original selected control, successfully encoded in this packet.
pub(in crate::conn) struct Written {
    handle: revision::Key,
    state: State,
    sent: Sent,
}

impl Written {
    pub(in crate::conn::output) fn into_parts(self) -> (revision::Key, State, Sent) {
        (self.handle, self.state, self.sent)
    }

    pub(in crate::conn::output) fn is_done(&self) -> bool {
        matches!(self.sent, Sent::Handshake)
    }

    pub(in crate::conn::output) fn is_path(&self) -> bool {
        matches!(self.sent, Sent::Challenge(_) | Sent::Response(_))
    }

    /// This packet already reports the connection's flow-control limit.
    pub(in crate::conn) fn is_blocked(&self) -> bool {
        matches!(self.sent, Sent::DataBlocked)
    }
}

const _: () = assert!(std::mem::size_of::<Written>() == 32);

const TOKEN_HEAD: [u8; 2] = [frame::TYPE_NEW_TOKEN, Address::WIRE_LEN as u8];
const TOKEN_FRAME: usize = TOKEN_HEAD.len() + Address::WIRE_LEN;
const _: () = assert!(Address::WIRE_LEN < 64);

enum Emission {
    OtherPath,
    Issue,
    Unavailable,
    Encoded(Sent),
}

impl Emission {
    fn from_write(write: Result<(), Error>, sent: Sent) -> Self {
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
    let mut sent = Sent::None;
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
            sent = Sent::Handshake;
            out.write_byte(frame::TYPE_HANDSHAKE_DONE)
        }
        delivery::Control::NewToken => {
            let Some(token) = path.origin.issued() else {
                return Emission::Issue;
            };
            out.write_slices([&TOKEN_HEAD, token])
        }
        delivery::Control::NewConnectionId(record) => {
            let Some((found, cid, token)) = path.local.identity(record.key()) else {
                return Emission::Unavailable;
            };
            if record.sequence() != found || cid.is_empty() {
                return Emission::Unavailable;
            }
            sent = Sent::Local(record.key().slot_index());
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
        (frame::TYPE_PATH_RESPONSE, Sent::Response(position))
    } else {
        (frame::TYPE_PATH_CHALLENGE, Sent::Challenge(position))
    };
    Emission::from_write(out.write_slices([&[kind], &entry.data]), sent)
}

pub(in crate::conn::output) fn fit<const MASK: u16, const ONLY: bool>(
    pending: &control::State,
    path: &path::State,
    route: path::OutputRoute,
    limit: usize,
) -> Option<bool> {
    for (_, slot) in storage::ready::<MASK, ONLY>(&pending.storage) {
        match append::<true, _>(
            &pending.probe,
            &slot.record,
            path,
            route.path(),
            &mut Room(limit),
        ) {
            Emission::OtherPath => continue,
            Emission::Encoded(_) => return Some(true),
            Emission::Issue => return Some(limit >= TOKEN_FRAME),
            Emission::Unavailable => return Some(false),
        }
    }
    None
}

pub(in crate::conn::output) fn ready<
    const MASK: u16,
    const ONLY: bool,
    W: frame::Writer + SpareExt,
    const N: usize,
>(
    pending: &control::State,
    controls: &mut array::Vec<Written, N>,
    records: Count,
    (path, mint): (&mut path::State, &mut impl issuer::Mint),
    route: path::OutputRoute,
    out: &mut W,
    elicit: &mut bool,
) -> Result<ControlFlow<()>, transmit::Admission> {
    let mut priority = ControlFlow::Continue(());
    let mut rows = storage::ready::<MASK, ONLY>(&pending.storage);
    while controls.len() < usize::from(records.get())
        && let Some(vacant) = controls.vacancy()
        && let Some((handle, slot)) = rows.next()
    {
        let sent = match append::<true, _>(&pending.probe, &slot.record, path, route.path(), out) {
            Emission::OtherPath => continue,
            Emission::Unavailable => return Ok(ControlFlow::Break(())),
            Emission::Encoded(sent) => sent,
            Emission::Issue => {
                let mut spare = out.spare();
                let Ok(mut header) = write::raw::Header::try_new(&mut spare) else {
                    return Ok(ControlFlow::Break(()));
                };
                let Ok(body) = header.spare().try_tail::<{ Address::WIRE_LEN }>(0) else {
                    return Ok(ControlFlow::Break(()));
                };
                let Some(peer) = path.ingress().peer() else {
                    unreachable!("peer")
                };
                let token = mint.try_issue(&peer)?;
                Commit::commit(body.tail(&token));
                header.commit(TOKEN_HEAD);
                Commit::commit(spare);
                *path.origin.token() = Some(NewToken::Issued(token));
                Sent::None
            }
        };
        vacant.insert(Written {
            handle,
            state: State::Ready,
            sent,
        });
        priority = ControlFlow::Break(());
        *elicit = true;
    }
    Ok(priority)
}

pub(in crate::conn::output) fn probes<W: frame::Writer, const N: usize>(
    pending: &control::State,
    controls: &mut array::Vec<Written, N>,
    path: &path::State,
    out: &mut W,
    elicit: &mut bool,
) {
    let round = pending.storage.round;
    let mut rows = storage::flight(&pending.storage);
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
            Sent::None,
        ),
        None => (
            out.write_slices([&[frame::TYPE_DATA_BLOCKED], value.as_ref()]),
            Sent::DataBlocked,
        ),
    };
    Emission::from_write(written, sent)
}

pub(in crate::conn) fn blocked<K, W: frame::Writer, const N: usize>(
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
