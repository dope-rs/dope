use crate::security::crypto::{Plain, error};
use std::{marker, num::NonZero, ops};

use o3::{
    base::{marker::ThreadBound, num::bounded},
    buffer::bytes::scope,
};
use rustls::quic;

use crate::{security::crypto, wire};
use crypto::op;
use wire::packet::{
    self,
    header::{self, Number, widths},
};

pub(super) struct Cipher<O> {
    pub(super) packet: Packet<O>,
    header: Box<dyn quic::HeaderProtectionKey>,
}

/// One admitted packet key with no ownership of the direction's header key.
#[repr(transparent)]
pub(crate) struct Packet<O> {
    packet: Box<dyn quic::PacketKey>,
    marker: marker::PhantomData<fn(O) -> O>,
    bound: ThreadBound,
}

impl<O> Cipher<O> {
    pub(in crate::security::crypto) fn try_new(
        keys: quic::DirectionalKeys,
    ) -> Result<Self, error::Dimensions> {
        let sample = keys.header.sample_len();
        let tag = keys.packet.tag_len();
        if sample != header::SAMPLE_LEN || tag != packet::TAG_LEN {
            return Err(error::Dimensions { sample, tag });
        }
        Ok(Self {
            packet: Packet::new(keys.packet, ThreadBound::NEW),
            header: keys.header,
        })
    }
}

impl<O> Packet<O> {
    fn new(packet: Box<dyn quic::PacketKey>, bound: ThreadBound) -> Self {
        Self {
            packet,
            marker: marker::PhantomData,
            bound,
        }
    }

    pub(in crate::security::crypto) fn try_next(
        &self,
        packet: Box<dyn quic::PacketKey>,
    ) -> Result<Self, error::Dimensions> {
        let tag = packet.tag_len();
        if tag != packet::TAG_LEN {
            return Err(error::Dimensions {
                sample: header::SAMPLE_LEN,
                tag,
            });
        }
        Ok(Self::new(packet, self.bound))
    }

    pub(in crate::security::crypto) fn seal_limit(&self) -> u64 {
        self.packet.confidentiality_limit()
    }

    pub(in crate::security::crypto) fn open_limit(&self) -> u64 {
        self.packet.integrity_limit()
    }
}

impl Cipher<op::Seal> {
    /// Packet admission retains a 16-byte sample and a 1..=4-byte number.
    pub(in crate::security::crypto) fn mask(
        &self,
        sample: &[u8; header::SAMPLE_LEN],
        first: &mut u8,
        number: &mut [u8],
    ) -> Result<(), error::Error> {
        self.header
            .encrypt_in_place(sample, first, number)
            .map_err(error::Error::HeaderEncrypt)
    }

    pub(in crate::security::crypto) fn seal(
        &self,
        number: Number,
        header: &[u8],
        body: &mut [u8],
    ) -> Result<[u8; packet::TAG_LEN], error::Error> {
        let tag = self
            .packet
            .packet
            .encrypt_in_place(number.get(), header, body)
            .map_err(error::Error::Encrypt)?;
        let bytes = tag.as_ref();
        bytes.try_into().or(Err(error::Error::TagDimensions {
            actual: bytes.len(),
            required: packet::TAG_LEN,
        }))
    }
}

impl Cipher<op::Open> {
    pub(super) fn unmask<'packet>(
        &self,
        wire: &'packet mut [u8],
        pn_at: NonZero<usize>,
        next: u64,
    ) -> Result<Plain<'packet>, error::Error> {
        let actual = wire.len();
        let required = pn_at.get() + header::SAMPLE_END;
        let Some(mut packet) = scope::raw::Window::<
            { header::SAMPLE_OFFSET },
            { header::SAMPLE_LEN },
        >::try_at(wire, pn_at) else {
            return Err(error::Error::Sample { actual, required });
        };
        let (first, number, sample) = packet.parts();
        self.header
            .decrypt_in_place(sample, first, number)
            .map_err(error::Error::HeaderDecrypt)?;
        let first = *first;
        let width = widths::Width::from_first(first);
        let pn_len = width.get();
        let short =
            u64::from(u32::from_be_bytes(*number) >> ((header::SAMPLE_OFFSET - pn_len) * 8));
        let Some(number) = Number::decode(next, short, width) else {
            return Err(error::Error::Number {
                next,
                truncated: short,
                width: pn_len as u8,
            });
        };
        let (head, body) = packet.split(bounded::U64::<0, 3>::mask(u64::from(first)));
        Ok(Plain {
            head,
            body,
            packet_number: number,
            first,
        })
    }
}

impl Packet<op::Open> {
    pub(super) fn open(
        &self,
        plain: Plain<'_>,
        reserved: u8,
    ) -> Result<(Number, ops::Range<usize>, u8), error::Error> {
        let Plain {
            head,
            body,
            packet_number: number,
            first,
        } = plain;
        let head_end = head.len();
        let bound = body.len();
        let bytes = self
            .packet
            .decrypt_in_place(number.get(), head, body)
            .map_err(error::Error::Decrypt)?;
        if bytes.len() > bound {
            return Err(error::Error::BodyDimensions {
                actual: bytes.len(),
                available: bound,
            });
        }
        Ok((number, head_end..head_end + bytes.len(), first & reserved))
    }
}

const _: () = {
    assert!(size_of::<Cipher<op::Seal>>() == size_of::<Cipher<op::Open>>());
};
