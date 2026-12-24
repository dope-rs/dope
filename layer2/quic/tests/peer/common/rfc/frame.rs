use crate::common::rfc;
use dope_quic::{codec, stream};

/// a frame (RFC 9000, 19 and RFC 9221, 4)
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Frame<'a> {
    Padding,
    Ping,
    Ack(rfc::Ack),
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
    Max(rfc::Limit),
    Blocked(rfc::Limit),
    /// NEW_CONNECTION_ID
    Issue {
        index: codec::Varint,
        prior: codec::Varint,
        id: rfc::Cid,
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
    /// raw bytes
    Raw(&'a [u8]),
}

impl<'a> Frame<'a> {
    /// whether it is ack-eliciting (RFC 9002, 2)
    pub(crate) const fn is_asking(&self) -> bool {
        !matches!(self, Self::Padding | Self::Ack(_) | Self::Close { .. })
    }

    /// reads a frame written by dope-quic, varints must be in their shortest form
    pub(crate) fn read(input: &mut &'a [u8]) -> Self {
        use crate::common::rfc::{
            number::{part, take},
            varint,
        };
        let kind = take(input, 1)[0];
        match kind {
            0 => {
                let zeros = input.iter().take_while(|byte| **byte == 0).count();
                take(input, zeros);
                Self::Padding
            }
            1 => Self::Ping,
            2 => Self::Ack(rfc::Ack::read(input)),
            4 => Self::Reset {
                id: varint(input).into(),
                code: varint(input),
                size: varint(input),
            },
            5 => Self::Stop {
                id: varint(input).into(),
                code: varint(input),
            },
            6 => Self::Crypto {
                offset: varint(input),
                bytes: part(input),
            },
            7 => Self::Token(part(input)),
            8..=15 => {
                let id = varint(input).into();
                let offset = if kind & 4 == 0 {
                    codec::Varint::ZERO
                } else {
                    varint(input)
                };
                let count = input.len();
                let bytes = if kind & 2 == 0 {
                    take(input, count)
                } else {
                    part(input)
                };
                Self::Stream {
                    id,
                    offset,
                    bytes,
                    fin: kind & 1 != 0,
                }
            }
            0x10..=0x13 => Self::Max(rfc::Limit::read(input, kind)),
            0x14..=0x17 => Self::Blocked(rfc::Limit::read(input, kind)),
            0x18 => Self::Issue {
                index: varint(input),
                prior: varint(input),
                id: {
                    let count = take(input, 1)[0];
                    rfc::Cid::new(take(input, count.into()))
                },
                token: *take(input, 16).first_chunk().expect("a token"),
            },
            0x19 => Self::Retire(varint(input)),
            0x1a => Self::Ask(*take(input, 8).first_chunk().expect("a question")),
            0x1b => Self::Answer(*take(input, 8).first_chunk().expect("an answer")),
            0x1c | 0x1d => {
                let app = kind == 0x1d;
                let code = varint(input);
                if !app {
                    varint(input);
                }
                let reason = part(input);
                Self::Close { app, code, reason }
            }
            0x1e => Self::Done,
            _ => {
                assert_eq!(kind, 0x31, "no frame of ours");
                Self::Datagram(part(input))
            }
        }
    }

    pub(crate) fn all(mut input: &'a [u8]) -> Vec<Self> {
        let mut all = Vec::new();
        while !input.is_empty() {
            all.push(Self::read(&mut input));
        }
        all
    }

    pub(crate) fn write(&self, out: &mut Vec<u8>) {
        use crate::common::rfc::number::block;
        let mut kind = |kind: u8, numbers: &[codec::Varint]| {
            out.push(kind);
            for value in numbers {
                use crate::common::rfc::number::put;
                put(out, value.get());
            }
        };
        match *self {
            Self::Padding => kind(0, &[]),
            Self::Ping => kind(1, &[]),
            Self::Ack(ref ack) => ack.write(out),
            Self::Reset { id, code, size } => kind(4, &[id.into(), code, size]),
            Self::Stop { id, code } => kind(5, &[id.into(), code]),
            Self::Crypto { offset, bytes } => {
                kind(6, &[offset]);
                block(out, bytes);
            }
            Self::Token(bytes) => {
                kind(7, &[]);
                block(out, bytes);
            }
            Self::Stream {
                id,
                offset,
                bytes,
                fin,
            } => {
                if offset == codec::Varint::ZERO {
                    kind(10 | u8::from(fin), &[id.into()]);
                } else {
                    kind(14 | u8::from(fin), &[id.into(), offset]);
                }
                block(out, bytes);
            }
            Self::Max(limit) => limit.write(0x10, out),
            Self::Blocked(limit) => limit.write(0x14, out),
            Self::Issue {
                index,
                prior,
                id,
                token,
            } => {
                kind(0x18, &[index, prior]);
                out.push(id.as_ref().len() as u8);
                out.extend_from_slice(id.as_ref());
                out.extend_from_slice(&token);
            }
            Self::Retire(index) => kind(0x19, &[index]),
            Self::Ask(data) => {
                kind(0x1a, &[]);
                out.extend_from_slice(&data);
            }
            Self::Answer(data) => {
                kind(0x1b, &[]);
                out.extend_from_slice(&data);
            }
            Self::Close { app, code, reason } => {
                if app {
                    kind(0x1d, &[code]);
                } else {
                    kind(0x1c, &[code, codec::Varint::ZERO]);
                }
                block(out, reason);
            }
            Self::Done => kind(0x1e, &[]),
            Self::Raw(bytes) => out.extend_from_slice(bytes),
            Self::Datagram(bytes) => {
                kind(0x31, &[]);
                block(out, bytes);
            }
        }
    }
}
