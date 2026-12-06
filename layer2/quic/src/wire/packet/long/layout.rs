use crate::wire::packet::long::{Proof, Read, Shape, Type};
use crate::wire::{
    packet::{self, decode},
    varint,
};
use o3::buffer::write::consume;
use std::{num::NonZero, ops};

pub(super) struct Prefix<'wire> {
    pub(super) first: u8,
    pub(super) kind: Type,
    pub(super) ids: packet::raw::Ids<'wire>,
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
        let ids = packet::raw::Ids::decode(input)?;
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
    pub(super) ids: packet::raw::Ids<'wire>,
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
