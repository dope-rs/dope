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

#[derive(Default)]
pub(super) struct Payloads {
    pub(super) bytes: usize,
    pub(super) datagrams: usize,
}

pub(super) struct Datagrams<'a, B> {
    queue: &'a mut VecDeque<B>,
    values: o3::base::Either<Option<B>, std::vec::IntoIter<B>>,
}

impl<B> Datagrams<'_, B> {
    pub(super) fn publish(&mut self) -> bool {
        let value = match &mut self.values {
            o3::base::Either::Left(one) => one.take(),
            o3::base::Either::Right(many) => many.next(),
        };
        let Some(value) = value else { return false };
        self.queue.push_back(value);
        true
    }
}

impl Payloads {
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
}

impl<'slots, 'wire> record::Records<'_, '_, 'slots, 'wire, '_, '_, '_, '_> {
    pub(super) fn prepare_datagrams<'q, B: Recv>(
        &self,
        backing: &impl sources::Backing<B>,
        queue: &'q mut VecDeque<B>,
    ) -> Result<Datagrams<'q, B>, detail::Unavailable> {
        use o3::base::Either;
        use std::num::NonZero;
        let count = self.payloads.datagrams;
        let values = match NonZero::new(count) {
            None => Either::Left(None),
            Some(count) => {
                let mut values = self
                    .as_slice()
                    .iter()
                    .filter_map(FrameRecord::datagram)
                    .map(|(wire, plan)| {
                        backing.datagram(Payload::try_new(self.body(), wire.clone(), plan.range())?)
                    });
                if count == NonZero::<usize>::MIN {
                    Either::Left(
                        values
                            .next()
                            .transpose()
                            .map_err(detail::Unavailable::Backing)?,
                    )
                } else {
                    // SAFETY: admission counted these rows before their backing was projected.
                    let values = unsafe { sources::raw::try_datagram(count, values) }?;
                    Either::Right(values.into_iter())
                }
            }
        };
        queue
            .try_reserve(count)
            .map_err(|error| detail::Unavailable::Queue {
                error,
                requested: count,
            })?;
        Ok(Datagrams { queue, values })
    }

    pub(super) fn read(
        &mut self,
        packet: frames::PacketKind,
        local: Initiator,
        slots: usize,
        max: Option<u64>,
        elicit: &mut bool,
    ) -> Result<Option<detail::Plan>, conn::Error> {
        let body = self.body();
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
                let Some(slot) = self.frames.vacancy() else {
                    return Err(conn::Error::FrameLimit {
                        actual: count + 1,
                        maximum: conn::MAX_FRAMES_PER_PACKET,
                    });
                };
                if packet.allows(kind, local) {
                    Some(slot)
                } else {
                    issue = Some(detail::Plan::ProtocolViolation);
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
                            action: conn::stream::state::Stop { code, key: None },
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
                        Kind::Ack(record::Ack { delay, ranges })
                    }
                    frame::TYPE_CRYPTO => {
                        let offset = cursor.varint().map_err(conn::Error::Frame)?;
                        let len = cursor.varint().map_err(conn::Error::Frame)?;
                        let bytes = cursor.data(len).map_err(conn::Error::Frame)?;
                        Fault::check_span(offset, len).map_err(conn::Error::Frame)?;
                        Kind::Crypto(record::CryptoRecord {
                            offset,
                            data: bytes,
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
                        let payload = match self.payloads.datagram(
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
                        issue = push_index(self.receives, index, detail::Slot::Receive);
                    } else if matches!(kind, frame::TYPE_STOP_SENDING | frame::TYPE_MAX_STREAM_DATA)
                    {
                        issue = push_index(self.sends, index, detail::Slot::Send);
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
        Some(detail::Plan::Capacity(detail::Capacity {
            slot,
            needed: conn::MAX_FRAMES_PER_PACKET + 1,
            available: conn::MAX_FRAMES_PER_PACKET,
        }))
    }
}
