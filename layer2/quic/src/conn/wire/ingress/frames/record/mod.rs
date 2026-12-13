use crate::errors::{self, detail};
use crate::stream::Recv;
use o3::{
    base::cell::region,
    buffer::{self, storage::NonEmpty},
    depot::array::init,
};
use std::{mem, ops};

use crate::conn::{
    self,
    stream::{resident, state::Stop},
    wire::{
        ingress::{bodies::Packet, events, frames},
        path::local,
    },
};
use crate::wire::ranges::plan;
use crate::{
    proto::recovery::{numbers, pmtud},
    runtime::mux::auth::Boundary,
    wire::{frame, packet::cid, stream, varint},
};
use frame::{ack::ranges, body, close, decode};
use plan::Record;

mod apply;
mod check;
mod records;
pub(in crate::conn) mod sources;
mod spaces;
mod storage;
mod streams;
pub(in crate::conn) use spaces::{Scratch, Spaces};

pub(in crate::conn) use records::Records;
pub(in crate::conn) use storage::{Group, Storage};

#[derive(Clone, Copy, Default)]
pub(in crate::conn) struct PayloadPlan {
    pub(in crate::conn) record: Record,
    start: u16,
}

impl PayloadPlan {
    pub(in crate::conn) fn range(self) -> ops::Range<usize> {
        let start = usize::from(self.start);
        start..start + self.record.bytes()
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Reserve {
    /// Packet bytes and at most MAX existing one-datagram gaps become ready.
    pub(in crate::conn) bytes: u32,
    pub(in crate::conn) gaps: u16,
    pub(in crate::conn) notice: Option<frame::Boundary>,
    first: u8,
    last: u8,
}

/// A row's kind, immutable identity, and kind-specific admission remain together.
pub(in crate::conn) struct FrameRecord<'wire> {
    id: stream::Id,
    kind: Kind<'wire>,
}

enum Kind<'wire> {
    Ping,
    Ack(Ack<'wire>),
    NewToken(NonEmpty<&'wire [u8]>),
    HandshakeDone,
    ConnectionClose {
        code: close::Code,
        reason: ops::Range<usize>,
    },
    NewConnectionId {
        notice: decode::Notice<cid::Ref<'wire>>,
        retire: decode::Retire,
    },
    RetireConnectionId {
        number: varint::VarInt,
    },
    PathChallenge {
        data: [u8; 8],
    },
    PathResponse {
        data: [u8; 8],
    },
    MaxData {
        limit: varint::VarInt,
    },
    MaxStreamData {
        limit: varint::VarInt,
    },
    StreamDataBlocked,
    MaxStreams {
        direction: stream::Direction,
        count: varint::VarInt,
    },
    Datagram(Datagram),
    Stream(StreamRecord),
    Reset(ResetRecord),
    Stop(StopRecord),
    Crypto(spaces::CryptoRecord<'wire>),
}

struct Datagram {
    data: ops::Range<usize>,
    payload: Option<PayloadPlan>,
}

#[derive(Clone, Copy)]
enum Status {
    Drop,
    Stream(Option<Reserve>),
    Transient,
}

pub(in crate::conn) struct StreamRecord {
    pub(in crate::conn) offset: varint::VarInt,
    wire: ops::Range<u16>,
    pub(in crate::conn) boundary: frame::Boundary,
    pub(in crate::conn) key: Option<resident::Key>,
    pub(in crate::conn) payload: PayloadPlan,
    admission: Status,
}

impl StreamRecord {
    pub(in crate::conn) fn data(&self) -> ops::Range<usize> {
        usize::from(self.wire.start)..usize::from(self.wire.end)
    }
}

struct ResetRecord {
    code: errors::Code,
    end: varint::VarInt,
    key: Option<resident::Key>,
    free: Option<u64>,
}

struct StopRecord {
    action: Stop,
    admitted: bool,
}

pub(in crate::conn) struct Ack<'wire> {
    pub(in crate::conn) delay: varint::VarInt,
    pub(in crate::conn) ranges: ranges::Validated<'wire>,
}

#[derive(Default)]
pub(super) struct Impact {
    pub(super) accepted_bytes: usize,
    pub(super) flow_control_bytes: u64,
    pub(super) stream: bool,
    pub(super) resident: bool,
    pub(super) event: bool,
}

impl FrameRecord<'_> {
    pub(super) fn datagram(&self) -> Option<(&ops::Range<usize>, PayloadPlan)> {
        let Kind::Datagram(record) = &self.kind else {
            return None;
        };
        Some((&record.data, record.payload?))
    }

    pub(in crate::conn) fn stream(&self) -> Option<&StreamRecord> {
        match &self.kind {
            Kind::Stream(stream) if matches!(stream.admission, Status::Stream(_)) => Some(stream),
            _ => None,
        }
    }

    pub(super) fn stored_dgram(&mut self) -> Option<(&ops::Range<usize>, &mut PayloadPlan)> {
        let Kind::Datagram(record) = &mut self.kind else {
            return None;
        };
        Some((&record.data, record.payload.as_mut()?))
    }
}

const _: () = assert!(pmtud::MAX_PMTU <= u16::MAX as u64);

fn reject<I: Copy, F: Copy, E: events::Sink<I, F>>(
    error: detail::Plan,
    observer: &mut events::Datagram<'_, I, F, E>,
) -> Result<frames::Disposition, conn::Error> {
    let code = error.close_code();
    observer.diagnostic(&detail::Diagnostic::Plan(error));
    code.map_or(Ok(frames::Disposition::Drop), Err)
}

pub(in crate::conn::wire::ingress) fn ingest<
    A: Boundary,
    P: buffer::raw::Source,
    const DOMAIN: u8,
    B: Recv,
    const TRACKED: usize,
    S,
    J: Copy,
    F: Copy,
    E,
>(
    packet: &Packet<P>,
    input: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    scratch: &mut conn::Workspace,
    (route, peer): (Option<local::Key>, A::Peer),
    source: S,
    observer: &mut events::Datagram<'_, J, F, E>,
) -> Result<(), conn::Error>
where
    S: sources::Source<B>,
    E: events::Sink<J, F>,
{
    use frames::Disposition;

    if input.protocol.egress.lifecycle.state.is_closing() {
        if input.protocol.egress.lifecycle.received().is_continue() {
            input.mark(conn::Effects::TRANSMIT);
        }
        return Ok(());
    }
    let meta = packet.meta;
    let epoch = meta.epoch();
    let local = input.peer.local;
    let Some(fresh) = epoch
        .bind(&input.receive.packet_numbers.spaces)
        .admit(meta.number())
    else {
        return Ok(());
    };
    let (cid, bytes) = packet.project(route);
    let slots = input
        .receive
        .datagram_capacity
        .get()
        .saturating_sub(input.receive.datagrams.len());
    let max = input.receive.local_max_datagram_frame_size;
    let mut elicit = false;
    let work = &mut scratch.storage;
    let buffers = &mut work.buffers;
    let storage = &mut work.records;
    let result = region::Seed::scope(&mut *storage.frames, |keys, frames| {
        region::Seed::scope(&mut storage.receives, |recv, receives| {
            region::Seed::scope(&mut storage.sends, |send, sends| {
                let mut records = Records {
                    body: bytes,
                    payloads: Default::default(),
                    close: None,
                    frames: &mut init::Prefix::new(frames, keys),
                    receives: &mut init::Prefix::new(receives, recv),
                    sends: &mut init::Prefix::new(sends, send),
                };
                if let Some(error) = records.read(meta.kind(), local, slots, max, &mut elicit)? {
                    return reject(error, observer);
                }
                if let Some(index) = records.close
                    && let Kind::ConnectionClose { code, reason } = &records.get(index).kind
                {
                    let conn = &mut *input;
                    check::validate(
                        &conn.streams.state,
                        records.as_slice(),
                        epoch.bind(&conn.protocol.egress.recovery.spaces).next_pn,
                        cid.as_ref(),
                    )?;
                    let reason =
                        body::resolve(bytes, reason.clone()).map_err(conn::Error::FrameBody)?;
                    use crate::conn::life::status::phase::Close;
                    use close::Code;
                    use o3::alloc::Global;

                    let mut buffer = mem::take(&mut conn.scratch.frames);
                    buffer.clear();
                    let reason = if buffer.capacity() < reason.len() {
                        drop(buffer);
                        match Global.try_vec(reason.len()) {
                            Ok(mut owned) => {
                                owned.extend_from_slice(reason);
                                Ok(owned)
                            }
                            Err(error) => Err(error),
                        }
                    } else {
                        buffer.extend_from_slice(reason);
                        Ok(buffer)
                    };
                    conn.protocol.egress.lifecycle.pending_close = Some(match *code {
                        Code::Application(error) => Close::PeerApplication {
                            error_code: error,
                            reason,
                        },
                        Code::Transport {
                            error_code: error,
                            frame_type: kind,
                        } => Close::PeerTransport {
                            error_code: error,
                            frame_type: kind,
                            reason,
                        },
                    });
                    if conn.drain().is_break() {
                        conn.mark(conn::Effects::LIFECYCLE);
                    }
                    conn.try_terminal(meta.now)?;
                    return Ok(frames::Disposition::Drop);
                }
                apply::packet::<A, DOMAIN, B, TRACKED, S, J, F, E>(
                    input,
                    &mut records,
                    buffers,
                    meta,
                    (cid, peer),
                    source,
                    observer,
                )
            })
        })
    });
    let machine = &mut *input;
    let result = match result {
        Ok(Disposition::Commit) => 'commit: {
            let idle = match machine
                .protocol
                .egress
                .try_idle(&machine.peer, Some(meta.now), None)
            {
                Ok(idle) => idle,
                Err(error) => break 'commit Err(conn::Error::Timing(error)),
            };
            if epoch == conn::Epoch::Handshake
                && matches!(local, stream::Initiator::Server)
                && machine.protocol.handshake.keys.long.initial().is_some()
            {
                machine.discard(conn::Epoch::Initial);
                machine.mark(conn::Effects::RECOVERY);
                if let Err(error) = machine.protocol.egress.try_update(
                    &machine.protocol.handshake.keys,
                    local,
                    meta.now,
                ) {
                    break 'commit Err(conn::Error::Timing(error));
                }
            }
            let schedule = machine
                .receive
                .packet_numbers
                .commit(epoch, fresh, elicit, meta.now);
            if let numbers::Schedule::Changed = schedule {
                machine.mark(conn::Effects::OUTPUT);
                machine.peer.reconcile.project(conn::DeadlineMode::Earlier);
            }
            machine.protocol.egress.activity.last_activity = Some(meta.now);
            machine.protocol.egress.recovery.timer.idle = idle;
            machine
                .protocol
                .egress
                .activity
                .ack_eliciting_sent_since_last_receive = false;
            Ok(())
        }
        Ok(Disposition::Drop) => 'drop: {
            if !machine.protocol.egress.lifecycle.state.is_closing() {
                let idle = match machine.protocol.egress.try_idle(
                    &machine.peer,
                    machine.protocol.egress.activity.last_activity,
                    None,
                ) {
                    Ok(idle) => idle,
                    Err(error) => {
                        break 'drop Err(conn::Error::Timing(machine.fail_timing(error)));
                    }
                };
                machine.protocol.egress.recovery.timer.idle = idle;
            }
            Ok(())
        }
        Err(error) => Err(error),
    };
    if let Err(error) = &result {
        machine.reject(error);
    }
    if machine.protocol.path.local.is_dirty() || machine.protocol.path.peer.is_dirty() {
        machine.mark(conn::Effects::ROUTING);
    }
    result
}
