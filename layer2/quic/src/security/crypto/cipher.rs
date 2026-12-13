use crate::security::crypto::{Plain, error};
use std::marker;

use o3::{
    base::{marker::ThreadBound, num::bounded},
    buffer::{self, bytes::scope},
    mem::Rejected,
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
    pub(super) fn unmask<P: buffer::raw::Mutable>(
        &self,
        mut packet: scope::Fixed<P, { header::SAMPLE_OFFSET }, { header::SAMPLE_LEN }>,
        next: u64,
    ) -> Result<Plain<P>, Rejected<P, error::Error>> {
        let mut window = packet.window();
        let (first, number, sample) = window.parts();
        if let Err(error) = self.header.decrypt_in_place(sample, first, number) {
            return Err(Rejected::new(
                packet.into_inner(),
                error::Error::HeaderDecrypt(error),
            ));
        }
        let first = *first;
        let width = widths::Width::from_first(first);
        let pn_len = width.get();
        let short =
            u64::from(u32::from_be_bytes(*number) >> ((header::SAMPLE_OFFSET - pn_len) * 8));
        let Some(number) = Number::decode(next, short, width) else {
            return Err(Rejected::new(
                packet.into_inner(),
                error::Error::Number {
                    next,
                    truncated: short,
                    width: pn_len as u8,
                },
            ));
        };
        Ok(Plain {
            packet: packet.split(bounded::U64::<0, 3>::mask(u64::from(first))),
            packet_number: number,
            first,
        })
    }
}

impl Packet<op::Open> {
    pub(super) fn open<P: buffer::raw::Mutable>(
        &self,
        plain: Plain<P>,
        reserved: u8,
    ) -> Result<(Number, scope::Selection<P>, u8), Rejected<P, error::Error>> {
        let Plain {
            mut packet,
            packet_number: number,
            first,
        } = plain;
        let (head, body) = packet.parts();
        let actual = match self.packet.decrypt_in_place(number.get(), head, body) {
            Ok(bytes) => bytes.len(),
            Err(error) => {
                return Err(Rejected::new(
                    packet.into_inner(),
                    error::Error::Decrypt(error),
                ));
            }
        };
        if let Err(room) = packet.try_trim(actual) {
            return Err(Rejected::new(
                packet.into_inner(),
                error::Error::BodyDimensions {
                    actual,
                    available: room,
                },
            ));
        }
        Ok((number, packet, first & reserved))
    }
}

const _: () = {
    assert!(size_of::<Cipher<op::Seal>>() == size_of::<Cipher<op::Open>>());
};
