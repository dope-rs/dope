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
    pub(super) ids: Ends,
    tail: &'wire [u8],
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
        let (ids, tail) = Ids::decode(input)?;
        Ok(Self {
            first,
            kind,
            ids: ids.ends,
            tail,
        })
    }

    pub(super) fn ensure(self, want: Type) -> Result<Self, decode::Error> {
        if self.kind != want {
            return Err(decode::Error::Type { first: self.first });
        }
        Ok(self)
    }

    fn extent(&self) -> usize {
        usize::from(self.ids.scid) + self.tail.len()
    }

    pub(super) fn initial(self) -> Result<Layout<ops::Range<usize>>, decode::Error> {
        let size = self.length(self.tail)?;
        let actual = self.extent();
        let start = actual - size.rest().len();
        let len = size.value().get() as usize;
        let end = start + len;
        let tail = size.rest().get(len..).ok_or(decode::Error::Underflow {
            actual,
            required: end,
        })?;
        self.measure(tail, start..end)
    }

    pub(super) fn plain(self) -> Result<Layout, decode::Error> {
        self.measure(self.tail, ())
    }

    fn length(&self, tail: &'wire [u8]) -> Result<varint::Decoded<'wire>, decode::Error> {
        varint::Decoded::parse(tail).map_err(|error| decode::Error::VarInt {
            offset: self.extent() - tail.len(),
            error: error.into(),
        })
    }

    /// Decoding the length consumes at least one byte, proving a nonempty packet extent.
    /// The admitted slice offset plus a 62-bit length fits usize.
    fn measure<T>(&self, tail: &'wire [u8], token: T) -> Result<Layout<T>, decode::Error> {
        let size = self.length(tail)?;
        let length = size.value().get() as usize;
        let pos = self.extent() - size.rest().len();
        let total = pos + length;
        let total = NonZero::<usize>::MIN.saturating_add(total - 1);
        Ok(Layout {
            proof: Proof {
                ids: self.ids,
                pn_offset: NonZero::<usize>::MIN.saturating_add(pos - 1),
            },
            token,
            length,
            packet_len: total,
        })
    }
}

pub(super) struct Layout<T = ()> {
    pub(super) proof: Proof,
    pub(super) token: T,
    pub(super) length: usize,
    pub(super) packet_len: NonZero<usize>,
}

impl<T> Layout<T> {
    pub(super) fn complete(self, actual: usize) -> Result<Self, decode::Error> {
        consume::Error::check(self.packet_len.get(), actual).map_err(decode::Error::Packet)?;
        Ok(self)
    }

    pub(super) fn into_read(self, shape: Shape) -> Read {
        Read {
            proof: self.proof,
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

fn end(input: &[u8], offset: u8) -> Result<(u8, &[u8]), decode::Error> {
    let start = usize::from(offset) + 1;
    let size = *input
        .get(usize::from(offset))
        .ok_or(decode::Error::Underflow {
            actual: input.len(),
            required: start,
        })?;
    let len = cid::Len::try_from(size).map_err(decode::Error::Cid)?;
    let end = start + usize::from(len.get());
    let tail = input.get(end..).ok_or(decode::Error::Underflow {
        actual: input.len(),
        required: end,
    })?;
    Ok((end as u8, tail))
}

impl<'wire> Ids<'wire> {
    pub(in crate::wire::packet) fn decode(
        input: &'wire [u8],
    ) -> Result<(Self, &'wire [u8]), decode::Error> {
        let (dcid, _) = end(input, 5)?;
        let (scid, tail) = end(input, dcid)?;
        Ok((Self::new(input, Ends { dcid, scid }), tail))
    }

    pub(super) const fn new(input: &'wire [u8], ends: Ends) -> Self {
        Self { input, ends }
    }

    pub(super) const fn bytes(self) -> &'wire [u8] {
        self.input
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
}

const _: () = {
    assert!(usize::BITS >= 64);
    assert!(5 + 2 * (1 + packet::MAX_CONNECTION_ID_LEN) <= u8::MAX as usize);
    assert!(size_of::<Ends>() == 2);
};
