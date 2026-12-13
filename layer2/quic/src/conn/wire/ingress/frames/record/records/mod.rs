use crate::conn;
use crate::conn::stream::state::Stop;
use crate::conn::wire::ingress::frames::{self, record};
use crate::errors::detail;
use crate::wire::{
    frame,
    ranges::plan,
    stream::{Direction, Id, Initiator},
    varint,
};
use frame::{close, decode, decode::error::Fault};
use o3::base::Either;
use o3::buffer::storage::NonEmpty;
use o3::depot::{
    array::{Radix, init},
    capacity,
};
use record::{FrameRecord, Kind, Spaces, Status, spaces};
use std::{collections::VecDeque, ops::Range, vec::IntoIter};

pub(super) mod sealed;

pub(super) struct Datagrams<'a, B> {
    pub(super) queue: &'a mut VecDeque<B>,
    pub(super) values: Either<Option<B>, IntoIter<B>>,
}

pub(in crate::conn) struct Records<'a, 'f, 'slots, 'wire, 'r, 'recv, 's, 'send> {
    pub(super) body: &'wire [u8],
    pub(super) payloads: Payloads,
    pub(super) close: Option<capacity::Key<'slots, u8>>,
    pub(super) frames:
        &'a mut init::Prefix<'f, 'slots, FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>,
    pub(super) receives:
        &'a mut init::Prefix<'r, 'recv, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }>,
    pub(super) sends:
        &'a mut init::Prefix<'s, 'send, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }>,
}

#[derive(Default)]
pub(super) struct Payloads {
    pub(super) bytes: usize,
    pub(super) datagrams: usize,
    crypto: Range<usize>,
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
        Ok(Some(record::PayloadPlan {
            record: plan,
            start: 0,
        }))
    }
}

impl<'slots, 'wire, 'r, 'recv> Records<'_, '_, 'slots, 'wire, 'r, 'recv, '_, '_> {
    pub(in crate::conn::wire::ingress::frames) fn sort(&mut self) {
        Radix::sort(self.receives, self.frames, |row| row.id.get());
        Radix::sort(self.sends, self.frames, |row| row.id.get());
    }

    pub(super) fn as_slice(&self) -> &[FrameRecord<'wire>] {
        self.frames.as_slice()
    }
    pub(in crate::conn) fn get(&self, index: capacity::Key<'slots, u8>) -> &FrameRecord<'wire> {
        self.frames.get(index)
    }
    pub(in crate::conn) fn group(
        &self,
        index: capacity::Key<'slots, u8>,
    ) -> Option<(Id, &[capacity::Key<'slots, u8>], record::Reserve)> {
        let frame = self.frames.get(index);
        let Kind::Stream(record::StreamRecord {
            admission: Status::Stream(Some(reserve)),
            ..
        }) = &frame.kind
        else {
            return None;
        };
        let span = usize::from(reserve.first)..=usize::from(reserve.last);
        Some((frame.id, self.receives.as_slice().get(span)?, *reserve))
    }
    pub(in crate::conn) fn source(
        &self,
    ) -> &init::Prefix<'r, 'recv, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }> {
        self.receives
    }

    pub(in crate::conn) fn body(&self) -> &'wire [u8] {
        self.body
    }

    pub(super) fn try_crypto<'crypto>(
        &mut self,
        spaces: &'crypto mut Spaces,
        epoch: conn::Epoch,
        scratch: &mut spaces::Scratch,
    ) -> Result<spaces::Cursor<'crypto>, spaces::Failure> {
        spaces.prepare(
            epoch,
            self.frames.as_mut_slice()[self.payloads.crypto.clone()]
                .iter_mut()
                .filter_map(|record| match &mut record.kind {
                    Kind::Crypto(record) => Some(record),
                    _ => None,
                }),
            scratch,
        )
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
                rest = tail;
                continue;
            }
            let slot = if issue.is_none() {
                let Some(slot) = self.frames.vacancy() else {
                    return Ok(Some(full(detail::Slot::Frame)));
                };
                if packet.allows(kind, local) {
                    Some(slot)
                } else {
                    issue = Some(detail::Plan::ProtocolViolation);
                    None
                }
            } else {
                if count == conn::MAX_FRAMES_PER_PACKET {
                    return Ok(Some(full(detail::Slot::Frame)));
                }
                None
            };
            let mut cursor = decode::Cursor::new(tail);
            let mut id = Id::ZERO;
            let index = 'row: {
                let value = match kind {
                    frame::TYPE_PING => Kind::Ping,
                    frame::TYPE_RESET_STREAM => {
                        id = cursor.id()?;
                        let code = cursor.varint()?.into();
                        let end = cursor.varint()?;
                        Kind::Reset(record::ResetRecord {
                            code,
                            end,
                            key: None,
                            free: None,
                        })
                    }
                    frame::TYPE_STOP_SENDING => {
                        id = cursor.id()?;
                        let code = cursor.varint()?.into();
                        Kind::Stop(record::StopRecord {
                            action: Stop { code, key: None },
                            admitted: false,
                        })
                    }
                    frame::TYPE_MAX_DATA => {
                        let limit = cursor.varint()?;
                        Kind::MaxData { limit }
                    }
                    frame::TYPE_MAX_STREAM_DATA => {
                        id = cursor.id()?;
                        let limit = cursor.varint()?;
                        Kind::MaxStreamData { limit }
                    }
                    frame::TYPE_DATA_BLOCKED => {
                        cursor.varint()?;
                        Kind::Ping
                    }
                    frame::TYPE_STREAM_DATA_BLOCKED => {
                        id = cursor.id()?;
                        cursor.varint()?;
                        Kind::StreamDataBlocked
                    }
                    frame::TYPE_MAX_STREAMS_BIDI | frame::TYPE_MAX_STREAMS_UNI => {
                        let count = cursor.count()?;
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
                        cursor.count()?;
                        Kind::Ping
                    }
                    t if t & 0xf8 == frame::TYPE_STREAM_BASE => {
                        id = cursor.id()?;
                        let offset = if t & frame::STREAM_FLAG_OFF != 0 {
                            cursor.varint()?
                        } else {
                            varint::VarInt::ZERO
                        };
                        let (bytes, len) = if t & frame::STREAM_FLAG_LEN != 0 {
                            let length = cursor.varint()?;
                            (cursor.data(length)?, length)
                        } else {
                            let bytes = cursor.tail();
                            let len = varint::VarInt::from_usize(bytes.len()).ok_or(
                                Fault::InvalidLength {
                                    offset: offset.get(),
                                    length: bytes.len() as u64,
                                },
                            )?;
                            (bytes, len)
                        };
                        Fault::check_span(offset, len)?;
                        let end = body.len() - cursor.rest().len();
                        Kind::Stream(record::StreamRecord {
                            offset,
                            wire: (end - bytes.len()) as u16..end as u16,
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
                        let largest = cursor.varint()?;
                        let delay = cursor.varint()?;
                        let count = cursor.varint()?;
                        let first = cursor.varint()?;
                        let ranges = cursor.ranges(count, largest, first)?;
                        if kind == frame::TYPE_ACK_ECN {
                            for _ in 0..3 {
                                cursor.skip()?;
                            }
                        }
                        Kind::Ack(record::Ack { delay, ranges })
                    }
                    frame::TYPE_CRYPTO => {
                        let offset = cursor.varint()?;
                        let len = cursor.varint()?;
                        let bytes = cursor.data(len)?;
                        Fault::check_span(offset, len)?;
                        if self.payloads.crypto.end == 0 {
                            self.payloads.crypto.start = count;
                        }
                        self.payloads.crypto.end = count + 1;
                        Kind::Crypto(spaces::CryptoRecord::new(offset, bytes))
                    }
                    frame::TYPE_NEW_TOKEN => {
                        let len = cursor.varint()?;
                        let Ok(token) = NonEmpty::try_new(cursor.data(len)?) else {
                            return Err(conn::Error::Frame(Fault::InvalidToken { length: 0 }));
                        };
                        Kind::NewToken(token)
                    }
                    frame::TYPE_DATAGRAM | frame::TYPE_DATAGRAM_LEN => {
                        let bytes = if kind == frame::TYPE_DATAGRAM_LEN {
                            let len = cursor.varint()?;
                            cursor.data(len)?
                        } else {
                            cursor.tail()
                        };
                        if slot.is_none() {
                            break 'row None;
                        }
                        let end = body.len() - cursor.rest().len();
                        let data = end - bytes.len()..end;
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
                        let seq = cursor.varint()?;
                        let retire = cursor.varint()?;
                        let (notice, retire) = decode::Notice::decode(&mut cursor, seq, retire)?;
                        Kind::NewConnectionId { notice, retire }
                    }
                    frame::TYPE_RETIRE_CONNECTION_ID => {
                        let number = cursor.varint()?;
                        Kind::RetireConnectionId { number }
                    }
                    frame::TYPE_PATH_CHALLENGE | frame::TYPE_PATH_RESPONSE => {
                        let data = *cursor.array::<8>()?;
                        if kind == frame::TYPE_PATH_CHALLENGE {
                            Kind::PathChallenge { data }
                        } else {
                            Kind::PathResponse { data }
                        }
                    }
                    frame::TYPE_CONNECTION_CLOSE | frame::TYPE_CONNECTION_CLOSE_APP => {
                        let wire = cursor.varint()?;
                        let code = if kind == frame::TYPE_CONNECTION_CLOSE_APP {
                            close::Code::Application(wire.into())
                        } else {
                            close::Code::Transport {
                                error_code: wire,
                                frame_type: cursor.varint()?,
                            }
                        };
                        let len = cursor.varint()?;
                        let reason = cursor.data(len)?;
                        let end = body.len() - cursor.rest().len();
                        Kind::ConnectionClose {
                            code,
                            reason: end - reason.len()..end,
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
        Some(full(slot))
    }
}

fn full(slot: detail::Slot) -> detail::Plan {
    detail::Plan::Capacity(detail::Capacity {
        slot,
        needed: conn::MAX_FRAMES_PER_PACKET + 1,
        available: conn::MAX_FRAMES_PER_PACKET,
    })
}
