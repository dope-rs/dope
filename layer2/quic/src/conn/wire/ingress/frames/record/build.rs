use crate::conn;
use crate::conn::wire::ingress::frames::{self, record};
use crate::errors::detail;
use crate::stream::Recv;
use crate::wire::{
    frame,
    ranges::plan,
    stream::{Direction, Id, Initiator},
    varint,
};
use frame::{body, close, decode, decode::error::Fault};
use o3::depot::{array::init, capacity};
use o3::mem::slice::Ext as _;
use record::{
    FrameRecord, Kind, Status,
    sources::{self, Payload},
    spaces,
};
use std::collections::VecDeque;

pub(super) struct Build<'slots> {
    pub(super) bytes: usize,
    datagrams: usize,
    pub(super) close: Option<capacity::Key<'slots, u8>>,
}

impl<'slots> Build<'slots> {
    pub(super) fn new() -> Self {
        Self {
            bytes: 0,
            datagrams: 0,
            close: None,
        }
    }

    pub(super) fn add_bytes(&mut self, bytes: usize) -> Result<(), detail::Plan> {
        let limit = u16::MAX as usize;
        if bytes > limit - self.bytes {
            return Err(detail::Plan::Bytes {
                current: self.bytes,
                additional: bytes,
                limit,
            });
        }
        self.bytes += bytes;
        Ok(())
    }

    fn datagram(
        &mut self,
        len: usize,
        used: usize,
        kind: u8,
        slots: usize,
        max: Option<u64>,
    ) -> Result<Option<record::PayloadPlan>, detail::Plan> {
        if max.is_none_or(|limit| used as u64 > limit) {
            return Err(detail::Plan::Datagram {
                len,
                length: if kind == frame::TYPE_DATAGRAM {
                    frame::Length::Implicit
                } else {
                    frame::Length::Explicit
                },
                maximum: max,
            });
        }
        if self.datagrams == slots {
            return Ok(None);
        }
        let plan = plan::Record::full(len).ok_or_else(|| detail::Payload::new(len))?;
        self.add_bytes(len)?;
        self.datagrams += 1;
        Ok(Some(record::PayloadPlan(u64::from(plan.bits()))))
    }

    pub(super) fn prepare<B: Recv>(
        &self,
        records: &record::Records<'_, '_, 'slots, '_, '_, '_, '_, '_>,
        backing: &impl sources::Backing<B>,
        queue: &mut VecDeque<B>,
    ) -> Result<(Option<B>, Vec<B>), detail::Unavailable> {
        use std::num::NonZero;
        let prepared = match NonZero::new(self.datagrams) {
            None => (None, Vec::new()),
            Some(count) => {
                let mut values = records
                    .as_slice()
                    .iter()
                    .filter_map(FrameRecord::datagram)
                    .map(|(wire, plan)| {
                        backing.datagram(Payload::try_new(
                            records.body(),
                            wire.clone(),
                            plan.range(),
                        )?)
                    });
                if count == NonZero::<usize>::MIN {
                    (
                        values
                            .next()
                            .transpose()
                            .map_err(detail::Unavailable::Backing)?,
                        Vec::new(),
                    )
                } else {
                    // SAFETY: each admitted DATAGRAM in this frame scope increments
                    // datagrams once. Preparing its backing changes only its byte offset.
                    (None, unsafe { sources::raw::try_datagram(count, values) }?)
                }
            }
        };
        queue
            .try_reserve(self.datagrams)
            .map_err(|error| detail::Unavailable::Queue {
                error,
                requested: self.datagrams,
            })?;
        Ok(prepared)
    }

    pub(super) fn read<'wire>(
        &mut self,
        records: &mut record::Records<'_, '_, 'slots, 'wire, '_, '_, '_, '_>,
        packet: frames::PacketKind,
        local: Initiator,
        slots: usize,
        max: Option<u64>,
        elicit: &mut bool,
    ) -> Result<Option<detail::Plan>, conn::Error> {
        let body = records.body();
        if body.is_empty() {
            return Err(conn::Error::ProtocolViolation);
        }
        let mut rest = body;
        let mut issue = None;
        let mut count = 0;
        while let Some((&kind, tail)) = rest.split_first() {
            if kind == frame::TYPE_PADDING {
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
                if packet.allows(kind, local) {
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
            let mut cursor = decode::Cursor::new(tail);
            let mut id = Id::ZERO;
            let index = 'row: {
                let value = match kind {
                    frame::TYPE_PING => Kind::Ping,
                    frame::TYPE_RESET_STREAM => {
                        id = cursor.id().map_err(conn::Error::Frame)?;
                        let code = cursor.varint().map_err(conn::Error::Frame)?.into();
                        let end = cursor.varint().map_err(conn::Error::Frame)?;
                        Kind::Reset(record::ResetRecord {
                            code,
                            end,
                            key: None,
                            free: None,
                        })
                    }
                    frame::TYPE_STOP_SENDING => {
                        id = cursor.id().map_err(conn::Error::Frame)?;
                        let code = cursor.varint().map_err(conn::Error::Frame)?.into();
                        Kind::Stop(record::StopRecord {
                            code,
                            key: None,
                            admitted: false,
                        })
                    }
                    frame::TYPE_MAX_DATA => {
                        let limit = cursor.varint().map_err(conn::Error::Frame)?;
                        Kind::MaxData { limit }
                    }
                    frame::TYPE_MAX_STREAM_DATA => {
                        id = cursor.id().map_err(conn::Error::Frame)?;
                        let limit = cursor.varint().map_err(conn::Error::Frame)?;
                        Kind::MaxStreamData { limit }
                    }
                    frame::TYPE_DATA_BLOCKED => {
                        cursor.varint().map_err(conn::Error::Frame)?;
                        Kind::Ping
                    }
                    frame::TYPE_STREAM_DATA_BLOCKED => {
                        id = cursor.id().map_err(conn::Error::Frame)?;
                        cursor.varint().map_err(conn::Error::Frame)?;
                        Kind::StreamDataBlocked
                    }
                    frame::TYPE_MAX_STREAMS_BIDI | frame::TYPE_MAX_STREAMS_UNI => {
                        let count = cursor.count().map_err(conn::Error::Frame)?;
                        Kind::MaxStreams {
                            direction: if kind == frame::TYPE_MAX_STREAMS_UNI {
                                Direction::Uni
                            } else {
                                Direction::Bidi
                            },
                            count,
                        }
                    }
                    frame::TYPE_STREAMS_BLOCKED_BIDI | frame::TYPE_STREAMS_BLOCKED_UNI => {
                        cursor.count().map_err(conn::Error::Frame)?;
                        Kind::Ping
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
                        Kind::Stream(record::StreamRecord {
                            offset,
                            data: body::locate(body, bytes),
                            boundary: if t & frame::STREAM_FLAG_FIN != 0 {
                                frame::Boundary::End
                            } else {
                                frame::Boundary::More
                            },
                            key: None,
                            payload: record::PayloadPlan::default(),
                            admission: Status::Drop,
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
                        Kind::Ack { delay, ranges }
                    }
                    frame::TYPE_CRYPTO => {
                        let offset = cursor.varint().map_err(conn::Error::Frame)?;
                        let len = cursor.varint().map_err(conn::Error::Frame)?;
                        let bytes = cursor.data(len).map_err(conn::Error::Frame)?;
                        Fault::check_span(offset, len).map_err(conn::Error::Frame)?;
                        Kind::Crypto(record::CryptoRecord {
                            offset,
                            data: body::locate(body, bytes),
                            step: spaces::Kind::Ignore,
                        })
                    }
                    frame::TYPE_NEW_TOKEN => {
                        let len = cursor.varint().map_err(conn::Error::Frame)?;
                        let bytes = cursor.data(len).map_err(conn::Error::Frame)?;
                        if len.get() == 0 {
                            return Err(conn::Error::Frame(Fault::InvalidToken { length: 0 }));
                        }
                        Kind::NewToken {
                            token: body::locate(body, bytes),
                        }
                    }
                    frame::TYPE_DATAGRAM | frame::TYPE_DATAGRAM_LEN => {
                        let bytes = if kind == frame::TYPE_DATAGRAM_LEN {
                            let len = cursor.varint().map_err(conn::Error::Frame)?;
                            cursor.data(len).map_err(conn::Error::Frame)?
                        } else {
                            cursor.tail()
                        };
                        if slot.is_none() {
                            break 'row None;
                        }
                        let data = body::locate(body, bytes);
                        let payload = match self.datagram(
                            data.len(),
                            cursor.used().get(),
                            kind,
                            slots,
                            max,
                        ) {
                            Ok(payload) => payload,
                            Err(error) => {
                                issue = Some(error);
                                break 'row None;
                            }
                        };
                        Kind::Datagram(record::Datagram { data, payload })
                    }
                    frame::TYPE_HANDSHAKE_DONE => Kind::HandshakeDone,
                    frame::TYPE_NEW_CONNECTION_ID => {
                        let seq = cursor.varint().map_err(conn::Error::Frame)?;
                        let retire = cursor.varint().map_err(conn::Error::Frame)?;
                        let (notice, retire) = decode::Notice::decode(&mut cursor, seq, retire)
                            .map_err(conn::Error::Frame)?;
                        Kind::NewConnectionId { notice, retire }
                    }
                    frame::TYPE_RETIRE_CONNECTION_ID => {
                        let number = cursor.varint().map_err(conn::Error::Frame)?;
                        Kind::RetireConnectionId { number }
                    }
                    frame::TYPE_PATH_CHALLENGE | frame::TYPE_PATH_RESPONSE => {
                        let data = *cursor.array::<8>().map_err(conn::Error::Frame)?;
                        if kind == frame::TYPE_PATH_CHALLENGE {
                            Kind::PathChallenge { data }
                        } else {
                            Kind::PathResponse { data }
                        }
                    }
                    frame::TYPE_CONNECTION_CLOSE | frame::TYPE_CONNECTION_CLOSE_APP => {
                        let wire = cursor.varint().map_err(conn::Error::Frame)?;
                        let code = if kind == frame::TYPE_CONNECTION_CLOSE_APP {
                            close::Code::Application(wire.into())
                        } else {
                            close::Code::Transport {
                                error_code: wire,
                                frame_type: cursor.varint().map_err(conn::Error::Frame)?,
                            }
                        };
                        let len = cursor.varint().map_err(conn::Error::Frame)?;
                        let reason = cursor.data(len).map_err(conn::Error::Frame)?;
                        Kind::ConnectionClose {
                            code,
                            reason: body::locate(body, reason),
                        }
                    }
                    _ => {
                        return Err(conn::Error::Frame(Fault::BadType { value: kind }));
                    }
                };
                let Some(slot) = slot else {
                    break 'row None;
                };
                Some(slot.insert(record::FrameRecord { id, kind: value }))
            };
            rest = cursor.rest();
            if !matches!(
                kind,
                frame::TYPE_ACK
                    | frame::TYPE_ACK_ECN
                    | frame::TYPE_CONNECTION_CLOSE
                    | frame::TYPE_CONNECTION_CLOSE_APP
            ) {
                *elicit = true;
            }
            if let Some(index) = index {
                if packet.is_app() {
                    if kind == frame::TYPE_RESET_STREAM || kind & 0xf8 == frame::TYPE_STREAM_BASE {
                        issue = push_index(records.receives, index, detail::Slot::Receive);
                    } else if matches!(kind, frame::TYPE_STOP_SENDING | frame::TYPE_MAX_STREAM_DATA)
                    {
                        issue = push_index(records.sends, index, detail::Slot::Send);
                    }
                }
                if matches!(
                    kind,
                    frame::TYPE_CONNECTION_CLOSE | frame::TYPE_CONNECTION_CLOSE_APP
                ) {
                    self.close.get_or_insert(index);
                }
            }
            count += 1;
        }
        Ok(issue)
    }
}

fn push_index<'slots>(
    indices: &mut init::Prefix<'_, '_, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }>,
    index: capacity::Key<'slots, u8>,
    slot: detail::Slot,
) -> Option<detail::Plan> {
    if let Some(vacancy) = indices.vacancy() {
        vacancy.insert(index);
        None
    } else {
        Some(detail::Plan::Capacity {
            slot,
            needed: conn::MAX_FRAMES_PER_PACKET + 1,
            available: conn::MAX_FRAMES_PER_PACKET,
        })
    }
}
