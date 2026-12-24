use crate::{codec, packet, stream};
use dope_sys::ring;

/// a frame (RFC 9000, 19)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Frame<'a> {
    Padding,
    Ping,
    Ack(codec::Ack<'a>),
    Reset {
        id: stream::Id,
        code: codec::Varint,
        size: codec::Varint,
    },
    Stop {
        id: stream::Id,
        code: codec::Varint,
    },
    Crypto {
        offset: codec::Varint,
        bytes: &'a [u8],
    },
    Token(&'a [u8]),
    Stream {
        id: stream::Id,
        offset: codec::Varint,
        bytes: &'a [u8],
        fin: bool,
    },
    Max(codec::Limit),
    Blocked(codec::Limit),
    /// NEW_CONNECTION_ID
    Issue {
        index: codec::Varint,
        prior: codec::Varint,
        id: packet::Cid,
        token: [u8; 16],
    },
    Retire(codec::Varint),
    /// PATH_CHALLENGE
    Ask([u8; 8]),
    /// PATH_RESPONSE
    Answer([u8; 8]),
    Close {
        app: bool,
        code: codec::Varint,
        reason: &'a [u8],
    },
    /// HANDSHAKE_DONE
    Done,
    Datagram(&'a [u8]),
}

impl<'a> Frame<'a> {
    /// a frame of a 1-RTT packet
    pub(crate) fn read(input: &mut codec::Reader<'a>) -> Result<Self, crate::Error> {
        let kind = input.byte().or(Err(codec::Code::Frame))?;
        Self::of(input, kind)
    }

    /// a frame of an Initial or Handshake packet, where few types are allowed (RFC 9000, 12.4)
    pub(crate) fn early(input: &mut codec::Reader<'a>) -> Result<Self, crate::Error> {
        let kind = input.byte().or(Err(codec::Code::Frame))?;
        if !matches!(kind, 0..=3 | 6 | 0x1c | 0x40..) {
            return Err(crate::Error::Wire(codec::Code::Protocol, kind));
        }
        Self::of(input, kind)
    }

    fn of(input: &mut codec::Reader<'a>, kind: u8) -> Result<Self, crate::Error> {
        let frame = if (8..=15).contains(&kind) {
            Self::stream(input, kind)
        } else {
            Self::body(input, kind)
        };
        frame.or(Err(crate::Error::Wire(codec::Code::Frame, kind)))
    }

    fn stream(input: &mut codec::Reader<'a>, kind: u8) -> Result<Self, codec::Short> {
        use crate::codec::part::head;
        let (id, offset) = head(input, kind)?;
        let bytes = if kind & 2 == 0 {
            input.rest()
        } else {
            input.block()?
        };
        Ok(Self::Stream {
            id,
            offset,
            bytes,
            fin: kind & 1 != 0,
        })
    }

    fn body(input: &mut codec::Reader<'a>, kind: u8) -> Result<Self, codec::Short> {
        Ok(match kind {
            0 => {
                input.zeros();
                Self::Padding
            }
            1 => Self::Ping,
            2 | 3 => Self::Ack(codec::Ack::read(input, kind == 3)?),
            4 => Self::Reset {
                id: input.varint()?.into(),
                code: input.varint()?,
                size: input.varint()?,
            },
            5 => Self::Stop {
                id: input.varint()?.into(),
                code: input.varint()?,
            },
            6 => Self::Crypto {
                offset: input.varint()?,
                bytes: input.block()?,
            },
            7 => {
                let token = input.block()?;
                if token.is_empty() {
                    return Err(codec::Short);
                }
                Self::Token(token)
            }
            0x10..=0x13 => Self::Max(limit(input, kind)?),
            0x14..=0x17 => Self::Blocked(limit(input, kind)?),
            0x18 => {
                let index = input.varint()?;
                let prior = input.varint()?;
                let len = input.byte()?;
                if prior > index || len == 0 {
                    return Err(codec::Short);
                }
                Self::Issue {
                    index,
                    prior,
                    id: packet::Cid::new(input.take(len.into())?).ok_or(codec::Short)?,
                    token: *input.array()?,
                }
            }
            0x19 => Self::Retire(input.varint()?),
            0x1a => Self::Ask(*input.array()?),
            0x1b => Self::Answer(*input.array()?),
            0x1c | 0x1d => {
                let app = kind == 0x1d;
                let code = input.varint()?;
                if !app {
                    input.varint()?;
                }
                Self::Close {
                    app,
                    code,
                    reason: input.block()?,
                }
            }
            0x1e => Self::Done,
            0x30 => Self::Datagram(input.rest()),
            0x31 => Self::Datagram(input.block()?),
            _ => return Err(codec::Short),
        })
    }

    pub(crate) fn write(&self, out: &mut codec::Writer<'_>) -> Result<(), ring::Full> {
        let at = out.at();
        let result = self.put(out);
        if result.is_err() {
            out.cut(at);
        }
        result
    }

    fn put(&self, out: &mut codec::Writer<'_>) -> Result<(), ring::Full> {
        match *self {
            Self::Padding => out.byte(0),
            Self::Ping => out.byte(1),
            Self::Ack(ack) => ack.write(out),
            Self::Reset { id, code, size } => {
                out.byte(4)?;
                out.varint(id.into())?;
                out.varint(code)?;
                out.varint(size)
            }
            Self::Stop { id, code } => {
                out.byte(5)?;
                out.varint(id.into())?;
                out.varint(code)
            }
            Self::Crypto { offset, bytes } => {
                out.byte(6)?;
                out.varint(offset)?;
                out.block(bytes)
            }
            Self::Token(bytes) => {
                out.byte(7)?;
                out.block(bytes)
            }
            Self::Stream {
                id,
                offset,
                bytes,
                fin,
            } => {
                use crate::codec::STREAM;
                let shifted = offset != codec::Varint::ZERO;
                out.byte(STREAM | u8::from(shifted) << 2 | u8::from(fin))?;
                out.varint(id.into())?;
                if shifted {
                    out.varint(offset)?;
                }
                out.block(bytes)
            }
            Self::Max(limit) => put(limit, 0x10, out),
            Self::Blocked(limit) => put(limit, 0x14, out),
            Self::Issue {
                index,
                prior,
                ref id,
                ref token,
            } => {
                let id = id.as_ref();
                out.byte(0x18)?;
                out.varint(index)?;
                out.varint(prior)?;
                out.byte(id.len() as u8)?;
                out.put(id)?;
                out.put(token)
            }
            Self::Retire(index) => {
                out.byte(0x19)?;
                out.varint(index)
            }
            Self::Ask(ref bytes) => {
                out.byte(0x1a)?;
                out.put(bytes)
            }
            Self::Answer(ref bytes) => {
                out.byte(0x1b)?;
                out.put(bytes)
            }
            Self::Close { app, code, reason } => {
                out.byte(0x1c | u8::from(app))?;
                out.varint(code)?;
                if !app {
                    out.byte(0)?;
                }
                out.block(reason)
            }
            Self::Done => out.byte(0x1e),
            Self::Datagram(bytes) => {
                use crate::codec::DATAGRAM;
                out.byte(DATAGRAM)?;
                out.block(bytes)
            }
        }
    }

    pub(crate) const fn is_asking(&self) -> bool {
        !matches!(self, Self::Padding | Self::Ack(_) | Self::Close { .. })
    }

    pub(crate) const fn is_probing(&self) -> bool {
        matches!(
            self,
            Self::Padding | Self::Issue { .. } | Self::Ask(_) | Self::Answer(_)
        )
    }
}

fn limit(input: &mut codec::Reader<'_>, kind: u8) -> Result<codec::Limit, codec::Short> {
    Ok(match kind & 3 {
        0 => codec::Limit::Data(input.varint()?),
        1 => codec::Limit::Stream(input.varint()?.into(), input.varint()?),
        _ => {
            use crate::stream::Dir;
            let count = input.varint()?;
            if count.get() > stream::Id::MOST {
                return Err(codec::Short);
            }
            codec::Limit::Streams(if kind & 1 == 0 { Dir::Bi } else { Dir::Uni }, count)
        }
    })
}

fn put(limit: codec::Limit, kind: u8, out: &mut codec::Writer<'_>) -> Result<(), ring::Full> {
    let value = match limit {
        codec::Limit::Data(value) => {
            out.byte(kind)?;
            value
        }
        codec::Limit::Stream(id, value) => {
            out.byte(kind + 1)?;
            out.varint(id.into())?;
            value
        }
        codec::Limit::Streams(dir, value) => {
            out.byte(kind + 2 + dir as u8)?;
            value
        }
    };
    out.varint(value)
}
