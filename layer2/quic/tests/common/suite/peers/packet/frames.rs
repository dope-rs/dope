use crate::common::suite::peers::packet::{Error, Session};
use dope_quic::{
    conn::Epoch,
    wire::frame::{self, decode::Cursor, decode::error::Fault},
};
use std::mem;

#[derive(Debug, PartialEq, Eq)]
pub enum Item<'a> {
    Padding,
    Ping,
    Done,
    Ack {
        largest: u64,
        count: u64,
        first: u64,
        ecn: bool,
    },
    Crypto {
        offset: u64,
        data: &'a [u8],
    },
    NewToken(&'a [u8]),
    NewCid {
        sequence: u64,
        prior: u64,
        id: &'a [u8],
        token: &'a [u8; 16],
    },
    Retire(u64),
    Challenge([u8; 8]),
    Response([u8; 8]),
    Stream {
        id: u64,
        offset: u64,
        fin: bool,
        data: &'a [u8],
    },
    Reset {
        id: u64,
        code: u64,
        size: u64,
    },
    Stop {
        id: u64,
        code: u64,
    },
    Datagram(&'a [u8]),
    MaxData(u64),
    MaxStreamsBidi(u64),
    MaxStreamsUni(u64),
    MaxStreamData {
        id: u64,
        maximum: u64,
    },
    DataBlocked(u64),
    StreamDataBlocked {
        id: u64,
        limit: u64,
    },
    StreamsBlocked,
    Close {
        code: u64,
        frame: u64,
        reason: &'a [u8],
    },
    AppClose {
        code: u64,
        reason: &'a [u8],
    },
}

impl<'a> Item<'a> {
    pub fn is_flow(&self) -> bool {
        matches!(
            self,
            Self::MaxData(_)
                | Self::MaxStreamsBidi(_)
                | Self::MaxStreamsUni(_)
                | Self::MaxStreamData { .. }
                | Self::DataBlocked(_)
                | Self::StreamDataBlocked { .. }
                | Self::StreamsBlocked
        )
    }

    fn read(tag: u8, fields: &mut Cursor<'a>) -> Result<Self, Fault> {
        Ok(match tag {
            frame::TYPE_PADDING => Self::Padding,
            frame::TYPE_PING => Self::Ping,
            frame::TYPE_HANDSHAKE_DONE => Self::Done,
            frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                let ecn = tag == frame::TYPE_ACK_ECN;
                let (largest, count, first) = ack(fields, ecn)?;
                Self::Ack {
                    largest,
                    count,
                    first,
                    ecn,
                }
            }
            frame::TYPE_CRYPTO => Self::Crypto {
                offset: fields.varint()?.get(),
                data: prefixed(fields)?,
            },
            frame::TYPE_NEW_TOKEN => Self::NewToken(prefixed(fields)?),
            frame::TYPE_NEW_CONNECTION_ID => {
                let sequence = fields.varint()?.get();
                let prior = fields.varint()?.get();
                let len = usize::from(fields.array::<1>()?[0]);
                Self::NewCid {
                    sequence,
                    prior,
                    id: fields.bytes(len, len)?,
                    token: fields.array()?,
                }
            }
            frame::TYPE_RETIRE_CONNECTION_ID => Self::Retire(fields.varint()?.get()),
            frame::TYPE_PATH_CHALLENGE => Self::Challenge(*fields.array()?),
            frame::TYPE_PATH_RESPONSE => Self::Response(*fields.array()?),
            frame::TYPE_RESET_STREAM => Self::Reset {
                id: fields.varint()?.get(),
                code: fields.varint()?.get(),
                size: fields.varint()?.get(),
            },
            frame::TYPE_STOP_SENDING => Self::Stop {
                id: fields.varint()?.get(),
                code: fields.varint()?.get(),
            },
            0x08..=0x0f => Self::Stream {
                id: fields.varint()?.get(),
                offset: stream_offset(fields, tag)?,
                fin: tag & frame::STREAM_FLAG_FIN != 0,
                data: payload(fields, tag & frame::STREAM_FLAG_LEN != 0)?,
            },
            frame::TYPE_DATAGRAM | frame::TYPE_DATAGRAM_LEN => {
                Self::Datagram(payload(fields, tag == frame::TYPE_DATAGRAM_LEN)?)
            }
            frame::TYPE_MAX_DATA => Self::MaxData(fields.varint()?.get()),
            frame::TYPE_MAX_STREAMS_BIDI => Self::MaxStreamsBidi(fields.varint()?.get()),
            frame::TYPE_MAX_STREAMS_UNI => Self::MaxStreamsUni(fields.varint()?.get()),
            frame::TYPE_MAX_STREAM_DATA => Self::MaxStreamData {
                id: fields.varint()?.get(),
                maximum: fields.varint()?.get(),
            },
            frame::TYPE_DATA_BLOCKED => Self::DataBlocked(fields.varint()?.get()),
            frame::TYPE_STREAM_DATA_BLOCKED => Self::StreamDataBlocked {
                id: fields.varint()?.get(),
                limit: fields.varint()?.get(),
            },
            frame::TYPE_STREAMS_BLOCKED_BIDI | frame::TYPE_STREAMS_BLOCKED_UNI => {
                fields.skip()?;
                Self::StreamsBlocked
            }
            frame::TYPE_CONNECTION_CLOSE => Self::Close {
                code: fields.varint()?.get(),
                frame: fields.varint()?.get(),
                reason: prefixed(fields)?,
            },
            frame::TYPE_CONNECTION_CLOSE_APP => Self::AppClose {
                code: fields.varint()?.get(),
                reason: prefixed(fields)?,
            },
            value => return Err(Fault::BadType { value }),
        })
    }
}

pub struct Frames<'a>(&'a [u8]);

impl<'a> Frames<'a> {
    pub fn new(body: &'a [u8]) -> Self {
        Self(body)
    }

    pub fn rest(&self) -> &'a [u8] {
        self.0
    }

    pub(crate) fn next_event(&mut self, peer: &mut Session) -> Result<Option<Item<'a>>, Error> {
        while let Some(item) = self.read().map_err(Error::Frame)? {
            match item {
                Item::Crypto { offset, data } => {
                    peer.crypto_data(Epoch::Application, offset, data)?
                }
                Item::Padding
                | Item::Ping
                | Item::Done
                | Item::NewToken(_)
                | Item::NewCid { .. }
                | Item::Retire(_) => {}
                item => return Ok(Some(item)),
            }
        }
        Ok(None)
    }

    pub fn read(&mut self) -> Result<Option<Item<'a>>, Fault> {
        let Some((&tag, tail)) = mem::take(&mut self.0).split_first() else {
            return Ok(None);
        };
        let mut fields = Cursor::new(tail);
        let frame = Item::read(tag, &mut fields)?;
        self.0 = fields.rest();
        Ok(Some(frame))
    }
}

impl<'a> Iterator for Frames<'a> {
    type Item = Result<Item<'a>, Fault>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read().transpose()
    }
}

fn prefixed<'a>(fields: &mut Cursor<'a>) -> Result<&'a [u8], Fault> {
    let len = fields.varint()?;
    fields.data(len)
}

fn payload<'a>(fields: &mut Cursor<'a>, has_len: bool) -> Result<&'a [u8], Fault> {
    if has_len {
        return prefixed(fields);
    }
    let len = fields.rest().len();
    fields.bytes(len, len)
}

fn ack(fields: &mut Cursor<'_>, ecn: bool) -> Result<(u64, u64, u64), Fault> {
    let largest = fields.varint()?;
    fields.skip()?;
    let count = fields.varint()?;
    let first = fields.varint()?;
    fields.ranges(count, largest, first)?;
    if ecn {
        for _ in 0..3 {
            fields.skip()?;
        }
    }
    Ok((largest.get(), count.get(), first.get()))
}

fn stream_offset(fields: &mut Cursor<'_>, tag: u8) -> Result<u64, Fault> {
    if tag & frame::STREAM_FLAG_OFF != 0 {
        Ok(fields.varint()?.get())
    } else {
        Ok(0)
    }
}

pub(super) fn handshake(peer: &mut Session, epoch: Epoch, mut rest: &[u8]) -> Result<bool, Error> {
    let mut elicits = false;
    while let Some((&tag, tail)) = rest.split_first() {
        let mut fields = Cursor::new(tail);
        match tag {
            frame::TYPE_PADDING => {}
            frame::TYPE_PING => elicits = true,
            frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                ack(&mut fields, tag == frame::TYPE_ACK_ECN).map_err(Error::Frame)?;
            }
            frame::TYPE_CRYPTO => {
                elicits = true;
                let offset = fields.varint().map_err(Error::Frame)?;
                peer.crypto_data(
                    epoch,
                    offset.get(),
                    prefixed(&mut fields).map_err(Error::Frame)?,
                )?;
            }
            frame::TYPE_CONNECTION_CLOSE => {
                fields.skip().map_err(Error::Frame)?;
                fields.skip().map_err(Error::Frame)?;
                prefixed(&mut fields).map_err(Error::Frame)?;
            }
            value => return Err(Error::Frame(Fault::BadType { value })),
        }
        rest = fields.rest();
    }
    Ok(elicits)
}

pub(super) fn early(mut rest: &[u8], expected: &[u8], taken: &mut usize) -> Result<(), Fault> {
    while let Some((&tag, tail)) = rest.split_first() {
        let mut fields = Cursor::new(tail);
        match tag {
            frame::TYPE_PADDING => {}
            0x08..=0x0f => {
                assert_eq!(fields.varint()?.get(), 0);
                assert_eq!(stream_offset(&mut fields, tag)?, *taken as u64);
                assert_eq!(tag & frame::STREAM_FLAG_FIN, 0);
                let bytes = payload(&mut fields, tag & frame::STREAM_FLAG_LEN != 0)?;
                let end = *taken + bytes.len();
                assert_eq!(expected.get(*taken..end), Some(bytes));
                *taken = end;
            }
            value => return Err(Fault::BadType { value }),
        }
        rest = fields.rest();
    }
    Ok(())
}
