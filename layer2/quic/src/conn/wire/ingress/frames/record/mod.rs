use crate::errors::{self, detail};
use crate::stream::Recv;
use o3::buffer;
use std::{mem, ops};

use crate::conn::{
    self,
    stream::{resident, state::Stop},
    wire::{
        ingress::{
            bodies::{Packet, sealed::project},
            events, frames,
        },
        path::local,
    },
};
use crate::wire::ranges::plan;
use crate::{
    proto::recovery::{numbers, pmtud},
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
#[repr(transparent)]
pub(in crate::conn) struct PayloadPlan(u64);

impl PayloadPlan {
    pub(in crate::conn) const fn record(self) -> Record {
        Record::from_bits(self.0 as u32)
    }

    const fn start(self) -> usize {
        (self.0 >> u32::BITS) as u16 as usize
    }

    pub(in crate::conn) fn range(self) -> ops::Range<usize> {
        let start = self.start();
        start..start + self.record().bytes()
    }

    fn set_record(&mut self, record: Record) {
        self.0 = u64::from(record.bits());
    }

    fn set_start(&mut self, start: usize) {
        self.0 = u64::from(self.0 as u32) | u64::from(start as u16) << u32::BITS;
    }
}

/// A row's kind, immutable identity, and kind-specific admission remain together.
pub(in crate::conn) struct FrameRecord<'wire> {
    id: stream::Id,
    kind: Kind<'wire>,
}

enum Kind<'wire> {
    Ping,
    Ack(Ack<'wire>),
    NewToken {
        token: ops::Range<usize>,
    },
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Drop,
    Stream,
    Transient,
}

pub(in crate::conn) struct StreamRecord {
    pub(in crate::conn) offset: varint::VarInt,
    pub(in crate::conn) data: ops::Range<usize>,
    pub(in crate::conn) boundary: frame::Boundary,
    pub(in crate::conn) key: Option<resident::Key>,
    pub(in crate::conn) payload: PayloadPlan,
    admission: Status,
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

pub(super) struct Impact {
    pub(super) accepted_bytes: usize,
    pub(super) stream_slots: usize,
    pub(super) event_slots: usize,
    pub(super) flow_control_bytes: u64,
}

impl Impact {
    const fn none() -> Self {
        Self {
            accepted_bytes: 0,
            stream_slots: 0,
            event_slots: 0,
            flow_control_bytes: 0,
        }
    }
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
            Kind::Stream(stream) if stream.admission == Status::Stream => Some(stream),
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
    route: Option<local::Key>,
    source: S,
    observer: &mut events::Datagram<'_, J, F, E>,
) -> Result<(), conn::Error>
where
    S: sources::Source<B>,
    E: events::Sink<J, F>,
{
    use frames::Disposition;

    let meta = packet.meta;
    let (cid, bytes) = project(packet, route);

    if input.protocol.egress.lifecycle.state.is_closing() {
        if input.protocol.egress.lifecycle.received().is_continue() {
            input.mark(conn::Effects::TRANSMIT);
        }
        return Ok(());
    }
    let epoch = meta.epoch();
    let local = input.peer.local;
    let Some(fresh) = epoch
        .bind(&input.receive.packet_numbers.spaces)
        .admit(meta.number())
    else {
        return Ok(());
    };
    let slots = input
        .receive
        .datagram_capacity
        .get()
        .saturating_sub(input.receive.datagrams.len());
    let max = input.receive.local_max_datagram_frame_size;
    let mut elicit = false;
    let work = &mut scratch.storage;
    let buffers = &mut work.buffers;
    buffers.segments.clear();
    buffers.parts.clear();
    let result = work.records.with(bytes, |mut records| {
        let body = records.body();
        if let Some(error) = records.read(meta.kind(), local, slots, max, &mut elicit)? {
            return reject(error, observer);
        }
        let now = meta.now;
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
            let reason = body::resolve(body, reason.clone()).map_err(conn::Error::FrameBody)?;
            use crate::conn::life::status::phase::Close;
            use close::Code;
            use o3::alloc::VecExt as _;

            let mut buffer = mem::take(&mut conn.scratch.frames);
            buffer.clear();
            let reason = if buffer.capacity() < reason.len() {
                drop(buffer);
                match Vec::try_new(reason.len()) {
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
            conn.try_terminal(now)?;
            return Ok(frames::Disposition::Drop);
        }
        apply::packet(input, &mut records, buffers, meta, cid, source, observer)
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
