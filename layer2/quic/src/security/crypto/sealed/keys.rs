use crate::{proto::recovery::numbers, security, wire};
use o3::{
    buffer::{self, bytes::scope},
    mem::Rejected,
};
use rustls::quic;
use security::{
    crypto::{
        KeyOperation, cipher,
        error::{Dimensions, Error},
        op,
    },
    qkdf::{self, origin},
};
use std::{marker, mem, num::NonZero, ops};
use wire::packet::{
    self,
    header::{self, Number},
    kind, long,
    short::Protected,
};

/// Packet protection branded by packet kind, sender origin, and operation.
#[repr(transparent)]
pub struct Key<K: kind::Kind, O: qkdf::KeyOrigin, U: KeyOperation> {
    cipher: cipher::Cipher<U>,
    kind: marker::PhantomData<fn() -> K>,
    origin: marker::PhantomData<fn() -> O>,
}

/// An application packet generation retaining its sender and operation proofs.
#[repr(transparent)]
pub(crate) struct Generation<O: qkdf::KeyOrigin, U: KeyOperation> {
    key: cipher::Packet<U>,
    origin: marker::PhantomData<fn() -> O>,
}

impl<K: kind::Kind, O: qkdf::KeyOrigin, U: KeyOperation> Key<K, O, U> {
    /// Admits the TLS owner's sample and tag dimensions after epoch and sender mapping.
    pub fn try_new(keys: quic::DirectionalKeys) -> Result<Self, Error> {
        Ok(Self {
            cipher: cipher::Cipher::try_new(keys)?,
            kind: marker::PhantomData,
            origin: marker::PhantomData,
        })
    }

    pub(crate) fn seal_limit(&self) -> u64 {
        self.cipher.packet.seal_limit()
    }

    pub(crate) fn open_limit(&self) -> u64 {
        self.cipher.packet.open_limit()
    }
}

impl<K: kind::Kind> Key<K, origin::Local, op::Seal> {
    pub(crate) fn protect<O: scope::Output<{ packet::TAG_LEN }>>(
        &self,
        mut draft: scope::Draft<O, { header::SAMPLE_OFFSET }, { packet::TAG_LEN }>,
        number: numbers::Sealing,
    ) -> Result<
        (
            scope::Filled<O::Full, { header::SAMPLE_OFFSET }, { packet::TAG_LEN }>,
            op::Protected<numbers::Sealing>,
        ),
        Error,
    > {
        let position = number.position();
        let (header, body) = draft.split(position);
        let tag = self.cipher.seal(number.protected(), header, body)?;
        let mut packet = draft.tail(&tag);
        let mut window = packet.window();
        let (first, encoded, sample) = window.prefix(position);
        self.cipher.mask(sample, first, encoded)?;
        Ok((packet, op::Protected::new(number)))
    }
}

impl<O: qkdf::KeyOrigin, U: KeyOperation> Key<kind::OneRtt, O, U> {
    /// Admits another packet generation while retaining this direction's header owner.
    pub(crate) fn try_next(
        &self,
        packet: Box<dyn quic::PacketKey>,
    ) -> Result<Generation<O, U>, Dimensions> {
        Ok(Generation {
            key: self.cipher.packet.try_next(packet)?,
            origin: marker::PhantomData,
        })
    }

    /// Replaces only the packet generation; the admitted header owner stays fixed.
    pub(crate) fn replace(&mut self, next: Generation<O, U>) -> Generation<O, U> {
        Generation {
            key: mem::replace(&mut self.cipher.packet, next.key),
            origin: marker::PhantomData,
        }
    }
}

impl<O: qkdf::KeyOrigin, U: KeyOperation> Generation<O, U> {
    pub(crate) fn try_next(&self, packet: Box<dyn quic::PacketKey>) -> Result<Self, Dimensions> {
        Ok(Self {
            key: self.key.try_next(packet)?,
            origin: marker::PhantomData,
        })
    }

    pub(crate) fn open_limit(&self) -> u64 {
        self.key.open_limit()
    }
}

impl<K: kind::Long, O: qkdf::KeyOrigin> Key<K, O, op::Open> {
    pub(crate) fn open_long<P: buffer::raw::Mutable>(
        &self,
        wire: P,
        pn_at: NonZero<usize>,
        next: u64,
    ) -> Result<(Number, scope::Selection<P>), Rejected<P, Error>> {
        let packet = match scope::Fixed::try_at(wire, pn_at) {
            Ok(packet) => packet,
            Err(wire) => {
                let actual = wire.as_ref().len();
                return Err(Rejected::new(
                    wire,
                    Error::Sample {
                        actual,
                        required: pn_at.get() + header::SAMPLE_END,
                    },
                ));
            }
        };
        let plain = self.cipher.unmask(packet, next)?;
        let (number, packet, bits) = self.cipher.packet.open(plain, 0x0c)?;
        if bits != 0 {
            return Err(Rejected::new(
                packet.into_inner(),
                Error::ReservedBits {
                    actual: bits,
                    mask: 0x0c,
                },
            ));
        }
        Ok((number, packet))
    }
}

impl<O: qkdf::KeyOrigin> Key<kind::OneRtt, O, op::Open> {
    pub fn decrypt<P: long::Buffer>(
        &self,
        sealed: Protected<P>,
        next: u64,
    ) -> Result<Opened<P>, Rejected<P, Error>> {
        let plain = self.cipher.unmask(sealed.into_header(), next)?;
        self.cipher.packet.open(plain, 0x18).map(Opened::new)
    }

    pub(crate) fn unprotect<'key, P: long::Buffer, C>(
        &'key self,
        sealed: Protected<P>,
        next: u64,
        select: impl FnOnce(Number, bool) -> (C, &'key cipher::Packet<op::Open>),
    ) -> Result<(C, Opened<P>), Rejected<P, Error>> {
        let plain = self.cipher.unmask(sealed.into_header(), next)?;
        let (selected, key) = select(plain.packet_number, plain.first & 0x04 != 0);
        Ok((selected, Opened::new(key.open(plain, 0x18)?)))
    }

    pub(crate) fn packet_key(&self) -> &cipher::Packet<op::Open> {
        &self.cipher.packet
    }
}

impl<O: qkdf::KeyOrigin> Generation<O, op::Open> {
    pub(crate) fn packet_key(&self) -> &cipher::Packet<op::Open> {
        &self.key
    }
}

const _: () = {
    assert!(
        mem::size_of::<Key<kind::Initial, origin::Client, op::Seal>>()
            == mem::size_of::<cipher::Cipher<op::Seal>>()
    );
};

pub struct Opened<P> {
    packet: scope::Selection<P>,
    number: header::Number,
    bits: u8,
}

impl<P> Opened<P> {
    fn new((number, packet, bits): (Number, scope::Selection<P>, u8)) -> Self {
        Self {
            packet,
            number,
            bits,
        }
    }

    pub const fn number(&self) -> header::Number {
        self.number
    }

    pub fn into_parts(self) -> (header::Number, P, ops::Range<usize>) {
        let (packet, body) = self.packet.into_parts();
        (self.number, packet, body)
    }

    pub(crate) fn into_bound(self) -> (Number, scope::Selection<P>) {
        (self.number, self.packet)
    }

    pub(crate) const fn is_valid(&self) -> bool {
        self.bits == 0
    }
}

impl<P: buffer::raw::Source> Opened<P> {
    pub fn body(&self) -> &[u8] {
        self.packet.as_slice()
    }
}
