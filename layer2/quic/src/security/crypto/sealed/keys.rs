use crate::{security, wire};
use o3::{buffer, mem::Rejected};
use rustls::quic;
use security::{
    crypto::{
        KeyOperation, Plain, cipher,
        error::{Dimensions, Error},
        op,
    },
    qkdf::{self, origin},
};
use std::{marker, mem, num::NonZero, ops};
use wire::packet::{
    cid,
    header::{self, Number},
    kind, long,
    short::Protected,
};

/// Packet protection branded by packet kind, sender origin, and operation.
#[repr(transparent)]
pub struct Key<K: kind::Kind, O: qkdf::KeyOrigin, U: KeyOperation> {
    pub(in crate::security::crypto) cipher: cipher::Cipher<U>,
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
    pub(crate) fn open_long(
        &self,
        wire: &mut [u8],
        pn_at: NonZero<usize>,
        next: u64,
    ) -> Result<(Number, ops::Range<usize>), Error> {
        let plain = self.cipher.unmask(wire, pn_at, next)?;
        let (number, body, bits) = self.cipher.packet.open(plain, 0x0c)?;
        if bits != 0 {
            return Err(Error::ReservedBits {
                actual: bits,
                mask: 0x0c,
            });
        }
        Ok((number, body))
    }
}

impl<O: qkdf::KeyOrigin> Key<kind::OneRtt, O, op::Open> {
    pub fn decrypt<P: long::Buffer>(
        &self,
        sealed: Protected<P>,
        next: u64,
    ) -> Result<Opened<P>, Rejected<P, Error>> {
        let (mut packet, cid) = sealed.into_parts();
        match self
            .short_plain(&mut packet, cid, next)
            .and_then(|plain| self.cipher.packet.open(plain, 0x18))
        {
            Ok(body) => Ok(Opened::new(packet, cid, body)),
            Err(error) => Err(Rejected::new(packet, error)),
        }
    }

    pub(crate) fn unprotect<'key, P: long::Buffer, C>(
        &'key self,
        sealed: Protected<P>,
        next: u64,
        select: impl FnOnce(Number, bool) -> (C, &'key cipher::Packet<op::Open>),
    ) -> Result<(C, Opened<P>), Rejected<P, Error>> {
        let (mut packet, cid) = sealed.into_parts();
        let result = self.short_plain(&mut packet, cid, next).and_then(|plain| {
            let (selected, key) = select(plain.packet_number, plain.first & 0x04 != 0);
            key.open(plain, 0x18).map(|opened| (selected, opened))
        });
        match result {
            Ok((selected, body)) => Ok((selected, Opened::new(packet, cid, body))),
            Err(error) => Err(Rejected::new(packet, error)),
        }
    }

    fn short_plain<'packet>(
        &self,
        packet: &'packet mut impl long::Buffer,
        cid: cid::Len,
        next: u64,
    ) -> Result<Plain<'packet>, Error> {
        let pn_at = NonZero::<usize>::MIN.saturating_add(usize::from(cid.get()));
        self.cipher.unmask(packet.as_mut(), pn_at, next)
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
    packet: P,
    number: header::Number,
    body: ops::Range<usize>,
    bits: u8,
    cid: cid::Len,
}

impl<P> Opened<P> {
    fn new(
        packet: P,
        cid: cid::Len,
        (number, body, bits): (header::Number, ops::Range<usize>, u8),
    ) -> Self {
        Self {
            packet,
            number,
            body,
            bits,
            cid,
        }
    }

    pub const fn number(&self) -> header::Number {
        self.number
    }

    pub(crate) const fn cid_len(&self) -> cid::Len {
        self.cid
    }

    pub fn into_parts(self) -> (header::Number, P, ops::Range<usize>) {
        (self.number, self.packet, self.body)
    }

    pub(crate) const fn is_valid(&self) -> bool {
        self.bits == 0
    }
}

impl<P: buffer::raw::Source> Opened<P> {
    pub fn body(&self) -> &[u8] {
        // SAFETY: authenticated decryption admitted this range of the retained source.
        unsafe { self.packet.as_ref().get_unchecked(self.body.clone()) }
    }
}
