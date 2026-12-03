use crate::conn::output::journals::table;
use std::time::Duration;

use super::crypto as chunks;
use super::sources;
use super::sources::Backing as _;
use super::{self as record, Kind, Status, check};
use crate::conn::output::recovery;
use crate::conn::stream::resident::slot::store::recv::map;
use crate::conn::wire::ingress::{events, frames};
use crate::conn::wire::path;
use crate::errors::detail::{self, Diagnostic};
use crate::proto::param;
use crate::proto::recovery::numbers;
use crate::proto::recovery::rtt;
use crate::wire::frame::decode::error::Fault;
use crate::wire::{
    frame,
    stream::{Direction, Initiator},
    varint,
};
use crate::{conn, stream};
use o3::mem::slice::Ext as _;
use o3::{alloc, depot::capacity};
use path::peer;
use recovery::epochs;

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(in crate::conn::wire::ingress) fn process_packet<S, J: Copy, F: Copy, E>(
        &mut self,
        workspace: &mut conn::Workspace,
        meta: frames::PacketMeta,
        cid: Option<frames::PacketCid<'_>>,
        bytes: &[u8],
        source: S,
        hooks: &mut E,
        identity: J,
        from: F,
        wire_len: usize,
    ) -> Result<(), conn::Error>
    where
        S: sources::Source<B>,
        E: events::Sink<J, F>,
    {
        use frames::Disposition;
        let input = self;

        if input.is_closing() {
            if input.egress.lifecycle.received() {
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
        let mut discarded = epochs::Discarded::default();
        let mut pending = conn::Effects::<TRACKED>::none();
        let (slots, max) = {
            let conn = &mut *input;
            (
                conn.receive
                    .datagram_capacity
                    .get()
                    .saturating_sub(conn.receive.datagrams.len()),
                conn.receive.local_max_datagram_frame_size,
            )
        };
        let mut elicit = false;
        let work = &mut workspace.storage;
        let buffers = &mut work.buffers;
        buffers.segments.clear();
        buffers.parts.clear();
        let result = work.records.with(bytes, |mut records| {
            let body = records.body();
            let mut build = record::Build::new(slots, max);
            let mut rest = bytes;
            let mut count = 0;
            let mut saw = false;
            let mut issue = None;
            while let Some((&kind, tail)) = rest.split_first() {
                if kind == frame::TYPE_PADDING {
                    saw = true;
                    rest = rest.split_while(|&byte| byte == frame::TYPE_PADDING).1;
                    continue;
                }
                let slot = if issue.is_none() {
                    let Some(slot) = records.frames.vacancy() else {
                        return Err(conn::Error::FrameLimit {
                            actual: count + 1,
                            maximum: conn::MAX_FRAMES_PER_PACKET,
                        });
                    };
                    if meta.kind().allows(kind, local) {
                        Some(slot)
                    } else {
                        issue = Some(conn::Error::ProtocolViolation.into());
                        None
                    }
                } else {
                    if count == conn::MAX_FRAMES_PER_PACKET {
                        return Err(conn::Error::FrameLimit {
                            actual: count + 1,
                            maximum: conn::MAX_FRAMES_PER_PACKET,
                        });
                    }
                    None
                };
                let mut cursor = frame::decode::Cursor::new(tail);
                let mut id = crate::wire::stream::Id::ZERO;
                let index = 'row: {
                    let index = match kind {
                        frame::TYPE_PING => {
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Ping,
                            })
                        }
                        frame::TYPE_RESET_STREAM => {
                            id = cursor.id().map_err(conn::Error::Frame)?;
                            let code = cursor.varint().map_err(conn::Error::Frame)?.into();
                            let end = cursor.varint().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Reset(record::ResetRecord {
                                    code,
                                    end,
                                    key: None,
                                    free: None,
                                }),
                            })
                        }
                        frame::TYPE_STOP_SENDING => {
                            id = cursor.id().map_err(conn::Error::Frame)?;
                            let code = cursor.varint().map_err(conn::Error::Frame)?.into();
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Stop(record::StopRecord {
                                    code,
                                    key: None,
                                    admitted: false,
                                }),
                            })
                        }
                        frame::TYPE_MAX_DATA => {
                            let maximum_data = cursor.varint().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::MaxData { maximum_data },
                            })
                        }
                        frame::TYPE_MAX_STREAM_DATA => {
                            id = cursor.id().map_err(conn::Error::Frame)?;
                            let maximum_stream_data =
                                cursor.varint().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::MaxStreamData {
                                    maximum_stream_data,
                                },
                            })
                        }
                        frame::TYPE_DATA_BLOCKED => {
                            cursor.varint().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Ping,
                            })
                        }
                        frame::TYPE_STREAM_DATA_BLOCKED => {
                            id = cursor.id().map_err(conn::Error::Frame)?;
                            cursor.varint().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::StreamDataBlocked,
                            })
                        }
                        frame::TYPE_MAX_STREAMS_BIDI | frame::TYPE_MAX_STREAMS_UNI => {
                            let max_streams = cursor.count().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::MaxStreams {
                                    direction: if kind == frame::TYPE_MAX_STREAMS_UNI {
                                        Direction::Uni
                                    } else {
                                        Direction::Bidi
                                    },
                                    max_streams,
                                },
                            })
                        }
                        frame::TYPE_STREAMS_BLOCKED_BIDI | frame::TYPE_STREAMS_BLOCKED_UNI => {
                            cursor.count().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Ping,
                            })
                        }
                        t if t & 0xf8 == frame::TYPE_STREAM_BASE => {
                            id = cursor.id().map_err(conn::Error::Frame)?;
                            let offset = if t & frame::STREAM_FLAG_OFF != 0 {
                                cursor.varint().map_err(conn::Error::Frame)?
                            } else {
                                varint::VarInt::ZERO
                            };
                            let (bytes, len) = if t & frame::STREAM_FLAG_LEN != 0 {
                                let length = cursor.varint().map_err(conn::Error::Frame)?;
                                (cursor.data(length).map_err(conn::Error::Frame)?, length)
                            } else {
                                let bytes = cursor.tail();
                                let len = varint::VarInt::from_usize(bytes.len())
                                    .ok_or(Fault::InvalidLength {
                                        offset: offset.get(),
                                        length: bytes.len() as u64,
                                    })
                                    .map_err(conn::Error::Frame)?;
                                (bytes, len)
                            };
                            Fault::check_span(offset, len).map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Stream(record::StreamRecord {
                                    offset,
                                    data: frame::body::locate(body, bytes),
                                    boundary: if t & frame::STREAM_FLAG_FIN != 0 {
                                        frame::Boundary::End
                                    } else {
                                        frame::Boundary::More
                                    },
                                    key: None,
                                    payload: record::PayloadPlan::default(),
                                    admission: Status::Drop,
                                }),
                            })
                        }
                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                            let largest = cursor.varint().map_err(conn::Error::Frame)?;
                            let delay = cursor.varint().map_err(conn::Error::Frame)?;
                            let count = cursor.varint().map_err(conn::Error::Frame)?;
                            let first = cursor.varint().map_err(conn::Error::Frame)?;
                            let ranges = cursor
                                .ranges(count, largest, first)
                                .map_err(conn::Error::Frame)?;
                            if kind == frame::TYPE_ACK_ECN {
                                for _ in 0..3 {
                                    cursor.skip().map_err(conn::Error::Frame)?;
                                }
                            }
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Ack { delay, ranges },
                            })
                        }
                        frame::TYPE_CRYPTO => {
                            let offset = cursor.varint().map_err(conn::Error::Frame)?;
                            let len = cursor.varint().map_err(conn::Error::Frame)?;
                            let bytes = cursor.data(len).map_err(conn::Error::Frame)?;
                            Fault::check_span(offset, len).map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Crypto(record::CryptoRecord {
                                    offset,
                                    data: frame::body::locate(body, bytes),
                                    step: chunks::Kind::Ignore,
                                }),
                            })
                        }
                        frame::TYPE_NEW_TOKEN => {
                            let len = cursor.varint().map_err(conn::Error::Frame)?;
                            let bytes = cursor.data(len).map_err(conn::Error::Frame)?;
                            if len.get() == 0 {
                                return Err(conn::Error::Frame(Fault::InvalidToken { length: 0 }));
                            }
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::NewToken {
                                    token: frame::body::locate(body, bytes),
                                },
                            })
                        }
                        frame::TYPE_DATAGRAM | frame::TYPE_DATAGRAM_LEN => {
                            let bytes = if kind == frame::TYPE_DATAGRAM_LEN {
                                let len = cursor.varint().map_err(conn::Error::Frame)?;
                                cursor.data(len).map_err(conn::Error::Frame)?
                            } else {
                                cursor.tail()
                            };
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            let data = frame::body::locate(body, bytes);
                            let len = data.len();
                            if build.max.is_none_or(|max| cursor.used().get() as u64 > max) {
                                issue = Some(detail::Plan::Datagram {
                                    len,
                                    length: if kind == frame::TYPE_DATAGRAM {
                                        frame::Length::Implicit
                                    } else {
                                        frame::Length::Explicit
                                    },
                                    maximum: build.max,
                                });
                                break 'row None;
                            }
                            let payload = if build.dgrams == 0 {
                                None
                            } else {
                                let Some(record) = crate::wire::ranges::plan::Record::full(len)
                                else {
                                    issue = Some(detail::Payload::new(len).into());
                                    break 'row None;
                                };
                                build.bytes = match record::Build::try_bytes(build.bytes, len) {
                                    Ok(total) => total,
                                    Err(error) => {
                                        issue = Some(error);
                                        break 'row None;
                                    }
                                };
                                build.dgrams -= 1;
                                Some(record::PayloadPlan(u64::from(record.bits())))
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::Datagram(record::Datagram { data, payload }),
                            })
                        }
                        frame::TYPE_HANDSHAKE_DONE => {
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::HandshakeDone,
                            })
                        }
                        frame::TYPE_NEW_CONNECTION_ID => {
                            let seq = cursor.varint().map_err(conn::Error::Frame)?;
                            let retire = cursor.varint().map_err(conn::Error::Frame)?;
                            let (notice, retire) =
                                frame::decode::Notice::decode(&mut cursor, seq, retire)
                                    .map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::NewConnectionId { notice, retire },
                            })
                        }
                        frame::TYPE_RETIRE_CONNECTION_ID => {
                            let sequence_number = cursor.varint().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::RetireConnectionId { sequence_number },
                            })
                        }
                        frame::TYPE_PATH_CHALLENGE | frame::TYPE_PATH_RESPONSE => {
                            let data = *cursor.array::<8>().map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: if kind == frame::TYPE_PATH_CHALLENGE {
                                    Kind::PathChallenge { data }
                                } else {
                                    Kind::PathResponse { data }
                                },
                            })
                        }
                        frame::TYPE_CONNECTION_CLOSE | frame::TYPE_CONNECTION_CLOSE_APP => {
                            let wire = cursor.varint().map_err(conn::Error::Frame)?;
                            let code = if kind == frame::TYPE_CONNECTION_CLOSE_APP {
                                frame::close::Code::Application(wire.into())
                            } else {
                                frame::close::Code::Transport {
                                    error_code: wire,
                                    frame_type: cursor.varint().map_err(conn::Error::Frame)?,
                                }
                            };
                            let len = cursor.varint().map_err(conn::Error::Frame)?;
                            let reason = cursor.data(len).map_err(conn::Error::Frame)?;
                            let Some(slot) = slot else {
                                break 'row None;
                            };
                            slot.insert(record::FrameRecord {
                                id,
                                kind: Kind::ConnectionClose {
                                    code,
                                    reason: frame::body::locate(body, reason),
                                },
                            })
                        }
                        _ => {
                            return Err(conn::Error::Frame(Fault::BadType { value: kind }));
                        }
                    };
                    Some(index)
                };
                rest = cursor.rest();
                saw = true;
                if !matches!(
                    kind,
                    frame::TYPE_ACK
                        | frame::TYPE_ACK_ECN
                        | frame::TYPE_CONNECTION_CLOSE
                        | frame::TYPE_CONNECTION_CLOSE_APP
                ) {
                    elicit = true;
                }
                if let Some(index) = index {
                    if meta.kind().is_app() {
                        if kind == frame::TYPE_RESET_STREAM
                            || kind & 0xf8 == frame::TYPE_STREAM_BASE
                        {
                            match records.receives.vacancy() {
                                Some(slot) => {
                                    slot.insert(index);
                                }
                                None => {
                                    issue = Some(detail::Plan::Capacity {
                                        slot: detail::Slot::Receive,
                                        needed: conn::MAX_FRAMES_PER_PACKET + 1,
                                        available: conn::MAX_FRAMES_PER_PACKET,
                                    });
                                }
                            }
                        } else if matches!(
                            kind,
                            frame::TYPE_STOP_SENDING | frame::TYPE_MAX_STREAM_DATA
                        ) {
                            match records.sends.vacancy() {
                                Some(slot) => {
                                    slot.insert(index);
                                }
                                None => {
                                    issue = Some(detail::Plan::Capacity {
                                        slot: detail::Slot::Send,
                                        needed: conn::MAX_FRAMES_PER_PACKET + 1,
                                        available: conn::MAX_FRAMES_PER_PACKET,
                                    });
                                }
                            }
                        }
                    }
                    if matches!(
                        kind,
                        frame::TYPE_CONNECTION_CLOSE | frame::TYPE_CONNECTION_CLOSE_APP
                    ) {
                        build.close.get_or_insert(index);
                    }
                }
                count += 1;
            }
            if !saw {
                return Err(conn::Error::ProtocolViolation);
            }
            match issue {
                Some(error) => {
                    let code = error.close_code();
                    if E::DIAGNOSTICS {
                        hooks.diagnostic(from, wire_len, &Diagnostic::Plan(error));
                    }
                    code.map_or(Ok(frames::Disposition::Drop), Err)
                }
                None => {
                    let now = meta.now;
                    if let Some(index) = build.close
                        && let Kind::ConnectionClose { code, reason } = &records.get(index).kind
                    {
                        let conn = &mut *input;
                        check::validate(
                            &conn.streams.state,
                            records.as_slice(),
                            epoch.bind(&conn.egress.recovery.spaces).next_pn,
                            cid.as_ref(),
                        )?;
                        let reason = frame::body::resolve(body, reason.clone())
                            .map_err(conn::Error::FrameBody)?;
                        use crate::conn::life::status::phase::Close;
                        use frame::close::Code;
                        use o3::alloc::VecExt as _;

                        let mut reason_buffer = std::mem::take(&mut conn.scratch.frames);
                        reason_buffer.clear();
                        let reason = if reason_buffer.capacity() < reason.len() {
                            drop(reason_buffer);
                            match Vec::try_new(reason.len()) {
                                Ok(mut owned) => {
                                    owned.extend_from_slice(reason);
                                    Ok(owned)
                                }
                                Err(error) => Err(error),
                            }
                        } else {
                            reason_buffer.extend_from_slice(reason);
                            Ok(reason_buffer)
                        };
                        conn.egress.lifecycle.pending_close = Some(match *code {
                            Code::Application(error_code) => {
                                Close::PeerApplication { error_code, reason }
                            }
                            Code::Transport {
                                error_code,
                                frame_type,
                            } => Close::PeerTransport {
                                error_code,
                                frame_type,
                                reason,
                            },
                        });
                        if conn.drain() {
                            pending.insert(conn::Effects::LIFECYCLE);
                        }
                        conn.try_terminal(now)?;
                        return Ok(frames::Disposition::Drop);
                    }
                    let conn = &mut *input;
                    let past = &mut discarded;
                    let conn::Machine {
                        egress,
                        control: ctrl,
                        handshake: hs,
                        path,
                        streams,
                        receive: rx,
                        peer,
                        ..
                    } = &mut *conn;
                    let queue = &mut streams.events;
                    let state = &mut streams.state;
                    records.sort();
                    let mut bytes = build.bytes;
                    let mut evcap = 0;
                    let credit = match 'reserve: {
                        let mut recv_n = 0;
                        let mut send_n = 0;
                        let mut resident = 0;
                        let mut credit = 0_u64;
                        let mut order = records.receives.as_slice();
                        while let Some(first) = order.first() {
                            let id = records.frames.get(*first).id();
                            let (indices, rest) =
                                order.split_while(|index| records.frames.get(*index).id() == id);
                            let impact = match (record::Group {
                                id,
                                indices,
                                frames: records.frames,
                            })
                            .plan(
                                state,
                                &mut buffers.segments,
                                &mut buffers.parts,
                            ) {
                                Ok(impact) => impact,
                                Err(error) => break 'reserve Err(detail::Plan::from(error)),
                            };
                            bytes = match record::Build::try_bytes(bytes, impact.accepted_bytes) {
                                Ok(bytes) => bytes,
                                Err(error) => break 'reserve Err(error),
                            };
                            recv_n += impact.stream_slots;
                            resident += usize::from(
                                impact.stream_slots != 0 && state.resident.key(id).is_none(),
                            );
                            evcap += impact.event_slots;
                            credit = match credit.checked_add(impact.flow_control_bytes) {
                                Some(credit) => credit,
                                None => {
                                    break 'reserve Err(detail::Plan::Credit {
                                        current: credit,
                                        additional: impact.flow_control_bytes,
                                    });
                                }
                            };
                            order = rest;
                        }
                        let mut order = records.sends.as_slice();
                        let mut receives = records.receives.as_slice();
                        while let Some(first) = order.first() {
                            let id = records.frames.get(*first).id();
                            let (indices, rest) =
                                order.split_while(|index| records.frames.get(*index).id() == id);
                            let mut group = record::SendGroup {
                                id,
                                indices,
                                frames: records.frames,
                                receives: &mut receives,
                            };
                            let slots = if group.has_stop() {
                                let impact = match state.plan_stop(id) {
                                    Ok(impact) => impact,
                                    Err(error) => break 'reserve Err(detail::Plan::from(error)),
                                };
                                if impact.active {
                                    group.admit_stops(impact.key);
                                }
                                evcap += impact.event_slots;
                                impact.stream_slots
                            } else {
                                match state.plan_credit(id) {
                                    Ok(slots) => slots,
                                    Err(error) => break 'reserve Err(detail::Plan::from(error)),
                                }
                            };
                            send_n += slots;
                            if slots != 0 && state.resident.key(id).is_none() {
                                resident += usize::from(group.receive().is_none());
                            }
                            order = rest;
                        }
                        if let Err(error) = detail::Plan::try_capacity(
                            detail::Slot::Receive,
                            recv_n,
                            state.receive.map.parts().available(),
                        ) {
                            break 'reserve Err(error);
                        }
                        if let Err(error) = detail::Plan::try_capacity(
                            detail::Slot::Send,
                            send_n,
                            state.transmit.map.vacancy(),
                        ) {
                            break 'reserve Err(error);
                        }
                        if let Err(error) = detail::Plan::try_capacity(
                            detail::Slot::Resident,
                            resident,
                            state.resident.available(),
                        ) {
                            break 'reserve Err(error);
                        }
                        state
                            .receive
                            .connection_window
                            .try_record(credit)
                            .map_err(detail::Plan::from)
                    } {
                        Ok(credit) => credit,
                        Err(error) => {
                            let code = error.close_code();
                            if E::DIAGNOSTICS {
                                hooks.diagnostic(from, wire_len, &Diagnostic::Plan(error));
                            }
                            return code.map_or(Ok(frames::Disposition::Drop), Err);
                        }
                    };
                    let mut crypto =
                        match records.try_crypto(&mut rx.crypto, epoch, &mut buffers.crypto) {
                            Ok(crypto) => crypto,
                            Err(chunks::Failure::Connection(error)) => return Err(error),
                            Err(chunks::Failure::Allocation(alloc::Exhausted)) => {
                                return Ok(frames::Disposition::Drop);
                            }
                        };
                    let mut discard = false;
                    let lifecycle = egress.lifecycle.state;
                    let mut migrated = false;
                    let result: Result<_, conn::Error> = 'apply: {
                        let frames = records.as_slice();
                        if let Err(error) = check::validate(
                            state,
                            frames,
                            epoch.bind(&egress.recovery.spaces).next_pn,
                            cid.as_ref(),
                        ) {
                            break 'apply Err(error);
                        }
                        let mut matched = false;
                        let mut non_probing = false;
                        let mut needs_reply = false;
                        for record in frames.iter() {
                            match &record.kind {
                                Kind::PathChallenge { .. } => needs_reply = true,
                                Kind::PathResponse { data } => {
                                    // A valid response belongs to its outstanding challenge,
                                    // independently of this packet's source or route capacity.
                                    pending.insert(conn::Effects::TRANSMIT);
                                    pending.project(conn::DeadlineMode::Exact);
                                    match path.try_respond(*data, now, ctrl) {
                                        Ok(path::probe::Completion::Unmatched) => {}
                                        Ok(path::probe::Completion::Accepted { .. }) => {
                                            matched = true
                                        }
                                        Err(
                                            capacity::Reason::Full
                                            | capacity::Reason::Allocation(
                                                alloc::Error::Exhausted | alloc::Error::Overflow,
                                            ),
                                        ) => break 'apply Ok(frames::Disposition::Drop),
                                    }
                                }
                                Kind::NewConnectionId { .. } => {}
                                _ => non_probing = true,
                            }
                        }
                        let non_probing = meta.kind() == frames::PacketKind::ONE_RTT && non_probing;
                        let intent = non_probing
                            .then(|| path.address.intent(meta.number()))
                            .flatten();
                        let mut route = None;
                        if let Some(cid) = cid.as_ref() {
                            let admission = if matched && intent.is_none() {
                                if needs_reply {
                                    Some(path::Admission::Respond)
                                } else {
                                    non_probing.then_some(path::Admission::Preserve)
                                }
                            } else {
                                Some(path::Admission::Validate)
                            };
                            if let Some(admission) = admission {
                                let (admitted, effects) =
                                    path.try_admit(ctrl, now, cid.pto, admission, needs_reply);
                                pending.merge(effects);
                                route = match admitted {
                                    Ok(route) => route,
                                    Err(error) => break 'apply Err(conn::Error::Path(error)),
                                };
                            }
                        }
                        if let Some(intent) = intent {
                            path.address.observe(intent);
                        }
                        let Ok(mut events) = queue.try_reserve(evcap) else {
                            break 'apply Ok(frames::Disposition::Drop);
                        };
                        let backing = match source.prepare(bytes, &mut records, buffers, state) {
                            Ok(store) => store,
                            Err(error) => {
                                if E::DIAGNOSTICS {
                                    hooks.diagnostic(
                                        from,
                                        wire_len,
                                        &Diagnostic::Preparation(error),
                                    );
                                }
                                break 'apply Ok(frames::Disposition::Drop);
                            }
                        };
                        let segs = &mut buffers.segments;
                        let parts = &mut buffers.parts;
                        let frames = records.as_slice();
                        let count = slots - build.dgrams;
                        let (single, many) = match std::num::NonZero::new(count) {
                            None => (None, Vec::new()),
                            Some(count) => {
                                let mut values = records
                                    .as_slice()
                                    .iter()
                                    .filter_map(record::FrameRecord::datagram)
                                    .map(|(wire, plan)| {
                                        backing.datagram(sources::Payload::try_new(
                                            body,
                                            wire.clone(),
                                            plan.range(),
                                        )?)
                                    });
                                if count == std::num::NonZero::<usize>::MIN {
                                    match values.next().transpose() {
                                        Ok(value) => (value, Vec::new()),
                                        Err(error) => {
                                            if E::DIAGNOSTICS {
                                                hooks.diagnostic(
                                                    from,
                                                    wire_len,
                                                    &Diagnostic::Datagram(
                                                        detail::Unavailable::Backing(error),
                                                    ),
                                                );
                                            }
                                            break 'apply Ok(frames::Disposition::Drop);
                                        }
                                    }
                                } else {
                                    // SAFETY: Build decremented its original allowance once for
                                    // each admitted DATAGRAM row. Preparation changes only the
                                    // payload offset; this same immutable row set yields that count.
                                    match unsafe { sources::raw::try_datagram(count, values) } {
                                        Ok(values) => (None, values),
                                        Err(error) => {
                                            if E::DIAGNOSTICS {
                                                hooks.diagnostic(
                                                    from,
                                                    wire_len,
                                                    &Diagnostic::Datagram(error),
                                                );
                                            }
                                            break 'apply Ok(frames::Disposition::Drop);
                                        }
                                    }
                                }
                            }
                        };
                        if let Err(error) = rx.datagrams.try_reserve(count) {
                            if E::DIAGNOSTICS {
                                hooks.diagnostic(
                                    from,
                                    wire_len,
                                    &Diagnostic::Datagram(detail::Unavailable::Queue {
                                        error,
                                        requested: count,
                                    }),
                                );
                            }
                            break 'apply Ok(frames::Disposition::Drop);
                        }
                        let mut dgrams = single.into_iter().chain(many);
                        let updated = {
                            use conn::stream::State;
                            let State {
                                resident, receive, ..
                            } = &mut *state;
                            receive.map.receive(
                                resident,
                                &mut buffers.streams,
                                &records,
                                &backing,
                                segs,
                                parts,
                                &mut events,
                            )
                        };
                        match updated {
                            Ok(()) => {}
                            Err(error) => {
                                if E::DIAGNOSTICS {
                                    hooks.diagnostic(from, wire_len, &Diagnostic::Streams(error));
                                }
                                break 'apply Ok(frames::Disposition::Drop);
                            }
                        }
                        state.receive.connection_window.record(credit);
                        if !frames.is_empty() {
                            pending.insert(conn::Effects::OUTPUT);
                        }
                        if evcap != 0 || dgrams.size_hint().0 != 0 {
                            pending.insert(conn::Effects::NOTIFY);
                        }
                        if needs_reply {
                            for record in frames {
                                if let Kind::PathChallenge { data } = &record.kind
                                    && ctrl.probe.try_reply(*data, route).is_err()
                                {
                                    break 'apply Ok(frames::Disposition::Drop);
                                }
                            }
                        }
                        for record in records.frames.as_mut_slice() {
                            let id = record.id;
                            match &mut record.kind {
                                Kind::Crypto(record) => {
                                    let kind = record.step;
                                    let next = &mut *crypto.next;
                                    let parts = crypto.parts.as_deref_mut();
                                    match kind {
                                        chunks::Kind::Ignore => {}
                                        chunks::Kind::Direct { start, len }
                                        | chunks::Kind::Reset { start, len } => {
                                            if len != 0 {
                                                let Some(end) = start.checked_add(len as usize)
                                                else {
                                                    break 'apply Err(
                                                        conn::Error::CryptoBufferExceeded,
                                                    );
                                                };
                                                let Some(msg) = body.get(start..end) else {
                                                    break 'apply Err(
                                                        conn::Error::CryptoBufferExceeded,
                                                    );
                                                };
                                                if let Err(error) = hs.read(
                                                    epoch,
                                                    msg,
                                                    egress,
                                                    ctrl,
                                                    path,
                                                    state,
                                                    &mut peer.transport_params,
                                                    local,
                                                    &mut pending,
                                                    hooks,
                                                    now,
                                                    identity,
                                                    from,
                                                ) {
                                                    break 'apply Err(error);
                                                }
                                                let Some(end) = next.checked_add(len as u64) else {
                                                    break 'apply Err(
                                                        conn::Error::CryptoBufferExceeded,
                                                    );
                                                };
                                                *next = end;
                                            }
                                            if matches!(kind, chunks::Kind::Reset { .. }) {
                                                let Some(parts) = parts else {
                                                    break 'apply Err(
                                                        conn::Error::CryptoBufferExceeded,
                                                    );
                                                };
                                                parts.reset(*next);
                                            }
                                        }
                                        chunks::Kind::Buffered {
                                            start,
                                            insert,
                                            drain,
                                            reset,
                                        } => {
                                            let Some(parts) = parts else {
                                                break 'apply Err(
                                                    conn::Error::CryptoBufferExceeded,
                                                );
                                            };
                                            if let Err(error) = parts.apply(insert, start, body) {
                                                break 'apply Err(error);
                                            }
                                            if let Some(span) = drain {
                                                let Some(msg) = parts.bytes(span) else {
                                                    break 'apply Err(
                                                        conn::Error::CryptoBufferExceeded,
                                                    );
                                                };
                                                if let Err(error) = hs.read(
                                                    epoch,
                                                    msg,
                                                    egress,
                                                    ctrl,
                                                    path,
                                                    state,
                                                    &mut peer.transport_params,
                                                    local,
                                                    &mut pending,
                                                    hooks,
                                                    now,
                                                    identity,
                                                    from,
                                                ) {
                                                    break 'apply Err(error);
                                                }
                                                let Some(consumed) =
                                                    span.end().checked_sub(span.start())
                                                else {
                                                    break 'apply Err(
                                                        conn::Error::CryptoBufferExceeded,
                                                    );
                                                };
                                                let Some(end) = next.checked_add(consumed as u64)
                                                else {
                                                    break 'apply Err(
                                                        conn::Error::CryptoBufferExceeded,
                                                    );
                                                };
                                                *next = end;
                                                if let Err(error) = parts.consume(span) {
                                                    break 'apply Err(error);
                                                }
                                            }
                                            if reset {
                                                parts.reset(*next);
                                            }
                                        }
                                    }
                                }
                                Kind::Ack { delay, ranges } => {
                                    let last = ranges.largest();
                                    let space = epoch.bind_mut(&mut egress.recovery.spaces);
                                    let advanced =
                                        space.largest_acked.is_none_or(|prior| last > prior);
                                    if advanced {
                                        space.largest_acked = Some(last);
                                    }
                                    if epoch == conn::Epoch::Application {
                                        hs.keys.acknowledge(last, now);
                                    }
                                    let wait = if epoch == conn::Epoch::Application
                                        && egress.lifecycle.handshake_confirmed
                                    {
                                        let shift = match &peer.transport_params {
                                            Some(params) => params.timing().ack_exponent(),
                                            None => param::DEFAULT_ACK_DELAY_EXPONENT,
                                        };
                                        let max = egress.recovery.peer_max_ack_delay;
                                        let delay = match delay.get().checked_mul(1_u64 << shift) {
                                            Some(delay) => Duration::from_micros(delay),
                                            None => max,
                                        };
                                        delay.min(max)
                                    } else {
                                        Duration::ZERO
                                    };
                                    pending.project(conn::DeadlineMode::Earlier);
                                    if let Err(error) = table::try_ack(
                                        egress,
                                        ctrl,
                                        hs,
                                        state,
                                        events.events(),
                                        &mut pending,
                                        epoch,
                                        wait,
                                        ranges,
                                        now,
                                        advanced,
                                        hooks,
                                        identity,
                                    ) {
                                        break 'apply Err(error);
                                    }
                                }
                                Kind::HandshakeDone => {
                                    egress.lifecycle.handshake_confirmed = true;
                                    epochs::discard(egress, hs, conn::Epoch::Initial);
                                    epochs::discard(egress, hs, conn::Epoch::Handshake);
                                    past.confirm();
                                    discard = true;
                                    pending.project(conn::DeadlineMode::Exact);
                                    if let Err(error) = egress.try_update(&hs.keys, local, now) {
                                        break 'apply Err(error.into());
                                    }
                                }
                                Kind::NewToken { token, .. } => {
                                    let Ok(token) = frame::body::resolve(body, token.clone())
                                    else {
                                        break 'apply Ok(frames::Disposition::Drop);
                                    };
                                    hs.peer.store_token(
                                        token,
                                        path.ingress().peer().map(crate::proto::path::Peer::addr),
                                    );
                                }
                                Kind::ConnectionClose { .. } => {
                                    break 'apply Ok(frames::Disposition::Drop);
                                }
                                Kind::NewConnectionId { notice, retire } => {
                                    match path.accept(notice.clone().into_owned(), *retire, ctrl) {
                                        Ok(path::Migration::Committed) => {
                                            migrated = true;
                                            pending.insert(conn::Effects::PATH);
                                        }
                                        Ok(path::Migration::Pending) => {}
                                        Err(peer::Error::Capacity(error)) => {
                                            if E::DIAGNOSTICS {
                                                hooks.diagnostic(
                                                    from,
                                                    wire_len,
                                                    &Diagnostic::Peer(error),
                                                );
                                            }
                                            break 'apply Ok(frames::Disposition::Drop);
                                        }
                                        Err(peer::Error::Connection(error)) => {
                                            break 'apply Err(error);
                                        }
                                    }
                                }
                                Kind::RetireConnectionId {
                                    sequence_number: seq,
                                } => {
                                    let Some(route) = cid else {
                                        break 'apply Ok(frames::Disposition::Drop);
                                    };
                                    if let Err(error) = path.local.retire(
                                        *seq,
                                        route.routed,
                                        route.bytes,
                                        ctrl,
                                        &mut egress.derived,
                                    ) {
                                        break 'apply Err(error);
                                    }
                                }
                                Kind::PathChallenge { .. } => {}
                                Kind::MaxData { maximum_data: max } => {
                                    let credit = &mut state.transmit.peer.data_credit;
                                    if *max > credit.limit() {
                                        credit.replace(*max, ctrl);
                                        state.transmit.wake_data();
                                    }
                                }
                                Kind::MaxStreamData {
                                    maximum_stream_data: max,
                                } => {
                                    state.open_peer(id);
                                    if let Err(error) = state.try_credit(
                                        id,
                                        *max,
                                        peer.transport_params.as_ref(),
                                        ctrl,
                                    ) {
                                        if E::DIAGNOSTICS {
                                            hooks.diagnostic(
                                                from,
                                                wire_len,
                                                &Diagnostic::Send { id, error },
                                            );
                                        }
                                        break 'apply Ok(frames::Disposition::Drop);
                                    }
                                }
                                Kind::StreamDataBlocked => {
                                    state.open_peer(id);
                                }
                                Kind::MaxStreams {
                                    direction: dir,
                                    max_streams: max,
                                } => {
                                    let max = max.get();
                                    let opened = *dir.bind(&state.local_initiated.opened);
                                    let limit = match dir {
                                        Direction::Bidi => &mut state.local_initiated.peer_max[0],
                                        Direction::Uni => &mut state.local_initiated.peer_max[1],
                                    };
                                    if max > *limit {
                                        let blocked = *limit < opened;
                                        *limit = max;
                                        if blocked {
                                            state.transmit.wake_streams(*dir);
                                        }
                                        if matches!(dir, Direction::Bidi) {
                                            state.receive.map.wake();
                                        }
                                    }
                                }
                                Kind::PathResponse { .. } => {}
                                Kind::Ping
                                | Kind::Datagram(_)
                                | Kind::Stream(_)
                                | Kind::Reset(_)
                                | Kind::Stop(_) => {}
                            }
                        }
                        for record in records.as_slice() {
                            let id = record.id;
                            match &record.kind {
                                Kind::Datagram(data) if data.payload.is_some() => {
                                    let Some(bytes) = dgrams.next() else {
                                        break 'apply Ok(frames::Disposition::Drop);
                                    };
                                    rx.datagrams.push_back(bytes);
                                }
                                Kind::Stream(stream) => match stream.admission {
                                    Status::Drop => {}
                                    Status::Stream => state.open_peer(id),
                                    Status::Transient => {
                                        state.open_peer(id);
                                        if state.is_recv_done(id) {
                                            continue;
                                        }
                                        let plan = stream.payload.record();
                                        let conn::stream::State {
                                            resident: table,
                                            receive: recv,
                                            ..
                                        } = &mut *state;
                                        let mut slots = recv.map.parts();
                                        let Some(mut slot) = slots
                                            .prepared(map::Id::new(id), stream.key, table)
                                            .insert(table)
                                        else {
                                            continue;
                                        };
                                        slot.observe(stream.offset, plan, stream.boundary);
                                        if plan.len() != 0
                                            || matches!(stream.boundary, frame::Boundary::End)
                                        {
                                            slot.push_read(&mut events, table);
                                        }
                                    }
                                },
                                Kind::Reset(reset) => {
                                    if let Some(free) = reset.free {
                                        state.open_peer(id);
                                        if state.is_recv_done(id) {
                                            continue;
                                        }
                                        let conn::stream::State {
                                            resident: table,
                                            receive: recv,
                                            ..
                                        } = &mut *state;
                                        let mut slots = recv.map.parts();
                                        let retire = match slots.prepared(
                                            map::Id::new(id),
                                            reset.key,
                                            table,
                                        ) {
                                            map::Slot::Occupied(mut slot) => {
                                                slot.reset(reset.end.get());
                                                slot.push_reset(&mut events, table, reset.code);
                                                match slot.try_reclaim() {
                                                    Ok(reclaim) => {
                                                        reclaim.remove(table, ctrl);
                                                        true
                                                    }
                                                    Err(slot) => {
                                                        slot.retain(ctrl);
                                                        false
                                                    }
                                                }
                                            }
                                            map::Slot::Vacant(_) => {
                                                events.reset_orphan(id, reset.code);
                                                true
                                            }
                                            map::Slot::Unavailable => continue,
                                        };
                                        state.receive.connection_window.release(free);
                                        if retire {
                                            state.close_recv(id, ctrl);
                                        }
                                    }
                                }
                                Kind::Stop(stop) if stop.admitted => {
                                    if let Err(error) = state.try_stop(
                                        stop.key,
                                        id,
                                        stop.code,
                                        peer.transport_params.as_ref(),
                                        ctrl,
                                        &mut events,
                                        &mut pending,
                                        hooks,
                                        identity,
                                    ) {
                                        if E::DIAGNOSTICS {
                                            hooks.diagnostic(
                                                from,
                                                wire_len,
                                                &Diagnostic::Send { id, error },
                                            );
                                        }
                                        break 'apply Ok(frames::Disposition::Drop);
                                    }
                                }
                                _ => {}
                            }
                        }
                        Ok(frames::Disposition::Commit)
                    };
                    // A committed CID/address transaction keeps its recovery effects even
                    // if a later frame fails. Preserve the packet's first error.
                    let settlement = 'settle: {
                        if !result
                            .as_ref()
                            .err()
                            .is_some_and(|error| error.close_code().is_some())
                        {
                            match path.try_migrate(ctrl) {
                                Ok(path::Migration::Committed) => {
                                    migrated = true;
                                    pending.insert(conn::Effects::PATH);
                                }
                                Ok(path::Migration::Pending) => {}
                                Err(reason) => {
                                    break 'settle Err(conn::Error::Path(path::Error::Peer(
                                        reason,
                                    )));
                                }
                            }
                        }
                        if migrated {
                            let epoch = conn::Epoch::Application;
                            egress
                                .recovery
                                .packet_journals
                                .requeue::<false, DOMAIN, B>(ctrl, hs, state);
                            egress.recovery.probe.count.reset();
                            egress.recovery.probe.allowance.clear();
                            egress.recovery.probe.epoch = None;
                            *epoch.bind_mut(&mut egress.recovery.streaks) = Default::default();
                            egress.recovery.rtt = rtt::RttTracker::default();
                            egress.cc.restart_path();
                            egress.activity.peer_address_validated = true;
                            if let Err(error) = egress.try_update(&hs.keys, local, now) {
                                break 'settle Err(error.into());
                            }
                        }
                        Ok(())
                    };
                    if discard {
                        rx.crypto.discard(conn::Epoch::Initial);
                        rx.crypto.discard(conn::Epoch::Handshake);
                    }
                    if lifecycle != egress.lifecycle.state {
                        pending.insert(conn::Effects::LIFECYCLE);
                    }
                    let result = result?;
                    settlement?;
                    Ok(result)
                }
            }
        });
        let machine = &mut *input;
        let result = match result {
            Ok(Disposition::Commit) => 'commit: {
                let idle = match machine.egress.try_idle(&machine.peer, Some(meta.now), None) {
                    Ok(idle) => idle,
                    Err(error) => break 'commit Err(conn::Error::Timing(error)),
                };
                if epoch == conn::Epoch::Handshake
                    && matches!(local, Initiator::Server)
                    && machine.handshake.keys.long.initial().is_some()
                {
                    machine.discard(conn::Epoch::Initial);
                    pending.insert(conn::Effects::RECOVERY);
                    if let Err(error) =
                        machine
                            .egress
                            .try_update(&machine.handshake.keys, local, meta.now)
                    {
                        break 'commit Err(conn::Error::Timing(error));
                    }
                }
                let schedule = machine
                    .receive
                    .packet_numbers
                    .commit(epoch, fresh, elicit, meta.now);
                discarded.apply(&mut machine.receive.packet_numbers);
                if let numbers::Schedule::Changed = schedule {
                    pending.insert(conn::Effects::OUTPUT);
                    pending.project(conn::DeadlineMode::Earlier);
                }
                machine.egress.activity.last_activity = Some(meta.now);
                machine.egress.recovery.timer.idle = idle;
                machine
                    .egress
                    .activity
                    .ack_eliciting_sent_since_last_receive = false;
                Ok(())
            }
            Ok(Disposition::Drop) => 'drop: {
                if !machine.is_closing() {
                    let idle = match machine.egress.try_idle(
                        &machine.peer,
                        machine.egress.activity.last_activity,
                        None,
                    ) {
                        Ok(idle) => idle,
                        Err(error) => {
                            break 'drop Err(conn::Error::Timing(machine.fail_timing(error)));
                        }
                    };
                    machine.egress.recovery.timer.idle = idle;
                }
                discarded.apply(&mut machine.receive.packet_numbers);
                Ok(())
            }
            Err(error) => Err(error),
        };
        if let Err(error) = &result {
            discarded.apply(&mut machine.receive.packet_numbers);
            machine.reject(error);
        }
        if machine.path.local.is_dirty() || machine.path.peer.is_dirty() {
            pending.insert(conn::Effects::ROUTING);
        }
        machine.peer.reconcile.merge(pending);
        result
    }
}
