use crate::codec;
use dope_sys::ring;
use dope_tls::rustls::quic;
use std::ops;

mod id;
pub(crate) mod ids;
mod seal;
mod sifted;
mod tokens;

pub(crate) use id::Id;
pub(crate) use seal::Seal;
pub(crate) use sifted::Sifted;
pub(crate) use tokens::Tokens;

pub(crate) const SHORT: usize = 1 + Id::SIZE;
pub(crate) const TAG: usize = 16;
/// our packet numbers always take four bytes
pub(crate) const NUMBER: usize = 4;
/// smallest packet we send; resets are one byte shorter and never answer one that short (RFC 9000, 10.3)
pub(crate) const SMALL: usize = 43;
/// smallest piece a stream is split for
pub(crate) const PIECE: usize = 32;
const LEAST: usize = 5 + TAG;

/// long header packet type
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Level {
    Initial,
    Early,
    Hand,
}

/// a connection ID, up to twenty bytes
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Cid {
    len: u8,
    bytes: [u8; Cid::MOST],
}

impl Cid {
    pub(crate) const MOST: usize = 20;

    pub(crate) fn new(bytes: &[u8]) -> Option<Self> {
        let mut id = Self::default();
        id.bytes.get_mut(..bytes.len())?.copy_from_slice(bytes);
        id.len = bytes.len() as u8;
        Some(id)
    }

    pub(crate) const fn lay(&self, room: &mut [u8; Self::MOST]) {
        *room = self.bytes;
    }

    pub(crate) const fn flow(&self) -> u32 {
        let [a, b, c, d, ..] = self.bytes;
        u32::from_be_bytes([a, b, c, d])
    }
}

impl From<u64> for Cid {
    fn from(id: u64) -> Self {
        let mut bytes = [0; Self::MOST];
        bytes[..8].copy_from_slice(&id.to_be_bytes());
        Self { len: 8, bytes }
    }
}

impl From<Id> for Cid {
    fn from(id: Id) -> Self {
        let mut bytes = [0; Self::MOST];
        bytes[..Id::SIZE].copy_from_slice(&id.bytes());
        let len = Id::SIZE as u8;
        Self { len, bytes }
    }
}

impl AsRef<[u8]> for Cid {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }
}

/// a packet header up to the packet number (RFC 9000, 17)
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Head {
    Short {
        id: Id,
    },
    Long {
        level: Level,
        to: Cid,
        from: Cid,
        token: ops::Range<usize>,
        body: ops::Range<usize>,
    },
    Retry {
        to: Cid,
        from: Cid,
        token: ops::Range<usize>,
    },
    Versions {
        to: Cid,
        from: Cid,
        list: ops::Range<usize>,
    },
    Other {
        to: ops::Range<usize>,
        from: ops::Range<usize>,
    },
}

impl Head {
    pub(crate) fn flow(bytes: &[u8]) -> u32 {
        let at = if bytes.first().is_some_and(|first| first & 0x80 != 0) {
            6
        } else {
            1
        };
        let word = bytes.get(at..).and_then(|rest| rest.first_chunk());
        word.map_or(0, |word| u32::from_be_bytes(*word))
    }

    pub(crate) fn short(bytes: &[u8]) -> Option<Id> {
        let [first, id @ ..] = bytes.first_chunk::<SHORT>()?;
        (first & 0xc0 == 0x40 && bytes.len() >= LEAST).then(|| Id::read(id))
    }

    pub(crate) fn read(bytes: &[u8]) -> Option<Self> {
        let mut input = codec::Reader::new(bytes);
        let first = input.byte().ok()?;
        if first < 0x80 {
            return Self::short(bytes).map(|id| Self::Short { id });
        }
        let version = u32::from_be_bytes(*input.array().ok()?);
        if version == 1 && first & 0x40 == 0 {
            return None;
        }
        let at = |input: &codec::Reader<'_>| bytes.len() - input.left();
        let to = cid(&mut input)?;
        let end = at(&input);
        let from = cid(&mut input)?;
        let start = at(&input);
        if version > 1 {
            return Some(Self::Other {
                to: end - to.len()..end,
                from: start - from.len()..start,
            });
        }
        let to = Cid::new(to)?;
        let from = Cid::new(from)?;
        if version == 0 {
            let list = start..bytes.len();
            return (!list.is_empty() && list.len().is_multiple_of(4)).then_some(Self::Versions {
                to,
                from,
                list,
            });
        }
        let (level, token) = match first & 0x30 {
            0 => {
                let token = input.block().ok()?;
                let end = at(&input);
                (Level::Initial, end - token.len()..end)
            }
            0x10 => (Level::Early, 0..0),
            0x20 => (Level::Hand, 0..0),
            _ => {
                let token = start..bytes.len().checked_sub(TAG)?;
                return (!token.is_empty()).then_some(Self::Retry { to, from, token });
            }
        };
        let rest = input.block().ok()?;
        let end = at(&input);
        (rest.len() >= 4 + TAG).then_some(Self::Long {
            level,
            to,
            from,
            token,
            body: end - rest.len()..end,
        })
    }

    pub(crate) fn versions(
        packet: &[u8],
        to: ops::Range<usize>,
        from: ops::Range<usize>,
        unused: u8,
        out: &mut codec::Writer<'_>,
    ) -> Result<(), ring::Full> {
        let to = packet.get(to).ok_or(ring::Full)?;
        let from = packet.get(from).ok_or(ring::Full)?;
        if out.room() < 11 + to.len() + from.len() {
            return Err(ring::Full);
        }
        out.put(&[0x80 | unused, 0, 0, 0, 0, from.len() as u8])?;
        out.put(from)?;
        out.byte(to.len() as u8)?;
        out.put(to)?;
        out.put(&1u32.to_be_bytes())
    }
}

fn cid<'a>(input: &mut codec::Reader<'a>) -> Option<&'a [u8]> {
    let len = input.byte().ok()?;
    input.take(u64::from(len)).ok()
}

fn parts(packet: &mut [u8], at: usize) -> Option<(&mut u8, &mut [u8; 4], &[u8; TAG])> {
    let (head, rest) = packet.split_at_mut_checked(at)?;
    let (number, rest) = rest.split_first_chunk_mut()?;
    Some((head.first_mut()?, number, rest.first_chunk()?))
}

/// a packet with its header protection removed (RFC 9001, 5.4)
pub(crate) struct Mask {
    pub(crate) first: u8,
    pub(crate) number: u64,
    pub(crate) body: usize,
}

impl Mask {
    pub(crate) const fn expand(low: u32, bits: u32, next: u64) -> u64 {
        let window = 1u64 << bits;
        let half = window >> 1;
        let number = (next & !(window - 1)) | low as u64;
        if number + half <= next && number < (1 << 62) - window {
            number + window
        } else if number > next + half && number >= window {
            number - window
        } else {
            number
        }
    }

    pub(crate) fn unmask(
        key: &(impl quic::HeaderProtectionKey + ?Sized),
        packet: &mut [u8],
        at: usize,
        next: u64,
    ) -> Option<Self> {
        let (first, number, sample) = parts(packet, at)?;
        key.decrypt_in_place(sample, first, number).ok()?;
        let width = (*first & 3) + 1;
        let bits = u32::from(width) * 8;
        let low = u32::from_be_bytes(*number) >> (32 - bits);
        Some(Self {
            first: *first,
            number: Self::expand(low, bits, next),
            body: at + usize::from(width),
        })
    }

    pub(crate) fn open(
        &self,
        key: &(impl quic::PacketKey + ?Sized),
        packet: &mut [u8],
    ) -> Option<ops::Range<usize>> {
        let (head, rest) = packet.split_at_mut_checked(self.body)?;
        let frames = key.decrypt_in_place(self.number, head, rest).ok()?;
        Some(self.body..self.body + frames.len())
    }

    pub(crate) fn seal(
        keys: (
            &(impl quic::HeaderProtectionKey + ?Sized),
            &(impl quic::PacketKey + ?Sized),
        ),
        number: u64,
        packet: &mut [u8],
        body: usize,
    ) -> Result<(), codec::Code> {
        let bad = codec::Code::Internal;
        let (head, rest) = packet.split_at_mut_checked(body).ok_or(bad)?;
        let (frames, tag) = rest.split_last_chunk_mut::<TAG>().ok_or(bad)?;
        let seal = keys.1.encrypt_in_place(number, head, frames);
        tag.copy_from_slice(seal.or(Err(bad))?.as_ref());
        let sample = rest.first_chunk::<TAG>().ok_or(bad)?;
        let (front, low) = head.split_last_chunk_mut::<NUMBER>().ok_or(bad)?;
        let first = front.first_mut().ok_or(bad)?;
        keys.0.encrypt_in_place(sample, first, low).or(Err(bad))
    }
}
