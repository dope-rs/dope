use crate::Packet;
use crate::wire::packet::long::{Proof, Read, Shape, Type};
use crate::wire::{
    packet::{self, cid, decode},
    varint,
};
use o3::buffer::{bytes::bounded, storage::provided, write::consume};
use std::{num::NonZero, ops};

pub trait Sealed {}

impl Sealed for &mut &mut [u8] {}

impl<'d, T: provided::Mutable<'d>> Sealed for &mut Packet<'_, 'd, T> {}

pub(super) struct Prefix<'wire> {
    pub(super) first: u8,
    pub(super) kind: Type,
    pub(super) ids: Ids<'wire>,
}

impl<'wire> Prefix<'wire> {
    pub(super) fn decode(input: &'wire [u8]) -> Result<Self, decode::Error> {
        if input.len() < 5 {
            return Err(decode::Error::Underflow {
                actual: input.len(),
                required: 5,
            });
        }
        let first = input[0];
        let kind = Type::decode(first)?;
        let ver = u32::from_be_bytes([input[1], input[2], input[3], input[4]]);
        if ver != packet::QUIC_V1 {
            return Err(decode::Error::Version { actual: ver });
        }
        let ids = Ids::decode(input)?;
        Ok(Self { first, kind, ids })
    }

    pub(super) fn ensure(self, want: Type) -> Result<Self, decode::Error> {
        if self.kind != want {
            return Err(decode::Error::Type { first: self.first });
        }
        Ok(self)
    }

    pub(super) fn initial(self) -> Result<Layout<'wire, ops::Range<usize>>, decode::Error> {
        let input = self.ids.bytes();
        let mut pos = self.ids.end();
        let size = decode_length(input, &mut pos)?;
        let end = pos + size.get() as usize;
        if end > input.len() {
            return Err(decode::Error::Underflow {
                actual: input.len(),
                required: end,
            });
        }
        self.measure(end, pos..end)
    }

    pub(super) fn plain(self) -> Result<Layout<'wire>, decode::Error> {
        let pos = self.ids.end();
        self.measure(pos, ())
    }

    /// Decoding the length consumes at least one byte, proving a nonempty packet extent.
    /// The admitted slice offset plus a 62-bit length fits usize.
    fn measure<T>(self, mut pos: usize, token: T) -> Result<Layout<'wire, T>, decode::Error> {
        let size = decode_length(self.ids.bytes(), &mut pos)?;
        let length = size.get() as usize;
        let total = pos + length;
        let total = NonZero::<usize>::MIN.saturating_add(total - 1);
        Ok(Layout {
            ids: self.ids,
            token,
            pn_offset: NonZero::<usize>::MIN.saturating_add(pos - 1),
            length,
            packet_len: total,
        })
    }
}

fn decode_length(input: &[u8], pos: &mut usize) -> Result<varint::VarInt, decode::Error> {
    let offset = *pos;
    let Some(tail) = input.get(offset..) else {
        return Err(decode::Error::Underflow {
            actual: input.len(),
            required: offset,
        });
    };
    let (length, used) = match varint::VarInt::decode(tail) {
        Ok(read) => read,
        Err(error) => return Err(decode::Error::VarInt { offset, error }),
    };
    *pos = offset + used;
    Ok(length)
}

#[derive(Clone)]
pub(super) struct Layout<'wire, T = ()> {
    pub(super) ids: Ids<'wire>,
    pub(super) token: T,
    pub(super) pn_offset: NonZero<usize>,
    pub(super) length: usize,
    pub(super) packet_len: NonZero<usize>,
}

impl<T> Layout<'_, T> {
    pub(super) fn complete(self) -> Result<Self, decode::Error> {
        consume::Error::check(self.packet_len.get(), self.ids.bytes().len())
            .map_err(decode::Error::Packet)?;
        Ok(self)
    }

    pub(super) fn into_read(self, shape: Shape) -> Read {
        Read {
            proof: Proof {
                ids: self.ids.ends(),
                pn_offset: self.pn_offset,
            },
            len: self.packet_len,
            shape,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Ends {
    dcid: u8,
    scid: u8,
}

#[derive(Clone, Copy)]
pub(in crate::wire::packet) struct Ids<'wire> {
    input: &'wire [u8],
    ends: Ends,
}

fn end(input: &[u8], offset: u8) -> Result<u8, decode::Error> {
    let start = usize::from(offset) + 1;
    let size = *input
        .get(usize::from(offset))
        .ok_or(decode::Error::Underflow {
            actual: input.len(),
            required: start,
        })?;
    let len = cid::Len::try_from(size).map_err(decode::Error::Cid)?;
    let end = start + usize::from(len.get());
    if end > input.len() {
        return Err(decode::Error::Underflow {
            actual: input.len(),
            required: end,
        });
    }
    Ok(end as u8)
}

impl<'wire> Ids<'wire> {
    pub(in crate::wire::packet) fn decode(input: &'wire [u8]) -> Result<Self, decode::Error> {
        let dcid = end(input, 5)?;
        let scid = end(input, dcid)?;
        Ok(Self {
            input,
            ends: Ends { dcid, scid },
        })
    }

    pub(super) const fn new(input: &'wire [u8], ends: Ends) -> Self {
        Self { input, ends }
    }

    pub(super) const fn bytes(self) -> &'wire [u8] {
        self.input
    }

    pub(super) const fn ends(self) -> Ends {
        self.ends
    }

    pub(in crate::wire::packet) const fn end(self) -> usize {
        self.ends.scid as usize
    }

    const fn id(self, start: u8, end: u8) -> cid::Ref<'wire> {
        let bytes = self
            .input
            .split_at(end as usize)
            .0
            .split_at(start as usize)
            .1;
        cid::Ref(bounded::Value::prefix(bytes))
    }

    pub(in crate::wire::packet) const fn dcid(self) -> cid::Ref<'wire> {
        self.id(6, self.ends.dcid)
    }

    pub(in crate::wire::packet) const fn scid(self) -> cid::Ref<'wire> {
        self.id(self.ends.dcid + 1, self.ends.scid)
    }

    pub(in crate::wire::packet) fn tail(self) -> &'wire [u8] {
        &self.input[self.end()..]
    }
}

const _: () = {
    assert!(usize::BITS >= 64);
    assert!(5 + 2 * (1 + packet::MAX_CONNECTION_ID_LEN) <= u8::MAX as usize);
    assert!(size_of::<Ends>() == 2);
};
