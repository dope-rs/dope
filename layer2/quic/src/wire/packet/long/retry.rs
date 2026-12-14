use aws_lc_rs::{aead, error};
use o3::{
    alloc,
    base::marker::ThreadBound,
    buffer::{
        bytes::bounded::{Suffix, Value},
        write::Sink,
    },
};
use subtle::ConstantTimeEq as _;

use crate::wire::packet::{self, cid, decode};

pub const INTEGRITY_KEY_V1: [u8; 16] = [
    0xbe, 0x0c, 0x69, 0x0b, 0x9f, 0x66, 0x57, 0x5a, 0x1d, 0x76, 0x6b, 0x54, 0xe3, 0x68, 0xc8, 0x4e,
];
pub const INTEGRITY_NONCE_V1: [u8; 12] = [
    0x46, 0x15, 0x99, 0xd3, 0x5d, 0x63, 0x2b, 0xf2, 0x23, 0x98, 0x25, 0xbb,
];
pub const INTEGRITY_TAG_LEN: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crypto {
    Key(error::Unspecified),
    Seal(error::Unspecified),
    Tag { actual: usize },
}

/// One worker's reusable QUIC v1 Retry integrity context.
#[derive(Debug)]
pub struct Key {
    key: aead::LessSafeKey,
    _bound: ThreadBound,
}

impl Key {
    pub fn try_new() -> Result<Self, Crypto> {
        let key =
            aead::UnboundKey::new(&aead::AES_128_GCM, &INTEGRITY_KEY_V1).map_err(Crypto::Key)?;
        Ok(Self {
            key: aead::LessSafeKey::new(key),
            _bound: ThreadBound::NEW,
        })
    }

    /// Authenticates empty plaintext with QUIC v1's fixed public key and nonce.
    pub fn tag_from_aad(&self, aad: &[u8]) -> Result<[u8; INTEGRITY_TAG_LEN], Crypto> {
        let nonce = aead::Nonce::assume_unique_for_key(INTEGRITY_NONCE_V1);
        let tag = self
            .key
            .seal_in_place_separate_tag(nonce, aead::Aad::from(aad), &mut [])
            .map_err(Crypto::Seal)?;
        let bytes = tag.as_ref();
        let Ok(tag) = bytes.try_into() else {
            return Err(Crypto::Tag {
                actual: bytes.len(),
            });
        };
        Ok(tag)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fault {
    Allocation {
        error: alloc::Error,
        requested: usize,
    },
    Crypto(Crypto),
}

/// A structurally valid Retry borrowing its wire bytes.
#[derive(Clone, Copy)]
pub struct Ref<'wire> {
    packet: super::Ids<'wire>,
}

/// A destination-bound, integrity-verified Retry.
pub struct Verified<'wire, 'storage> {
    scid: cid::Ref<'wire>,
    token: &'storage [u8],
}

impl<'wire> Ref<'wire> {
    pub fn encode_into<S: Sink>(
        out: &mut S,
        ver: u32,
        dcid: cid::Ref<'_>,
        scid: cid::Ref<'_>,
        token: &[u8],
    ) -> Result<(), S::Error> {
        out.write_slices([
            &[packet::FORM_LONG | packet::FIXED_BIT | packet::LONG_RETRY],
            &ver.to_be_bytes(),
            &[dcid.length().get()],
            dcid.into_slice(),
            &[scid.length().get()],
            scid.into_slice(),
            token,
        ])
    }

    pub fn decode(input: &'wire [u8]) -> Result<Self, decode::Error> {
        let prefix = super::Prefix::decode(input)?.ensure(super::Type::Retry)?;
        let packet = super::Ids::new(input, prefix.ids);
        let required = packet.end() + INTEGRITY_TAG_LEN;
        if input.len() < required {
            return Err(decode::Error::Underflow {
                actual: input.len(),
                required,
            });
        }
        Ok(Self { packet })
    }

    pub const fn dcid(self) -> cid::Ref<'wire> {
        self.packet.dcid()
    }

    pub const fn scid(self) -> cid::Ref<'wire> {
        self.packet.scid()
    }

    /// Verifies Retry and promotes its token into `storage`.
    pub fn verify_into<'storage>(
        self,
        odcid: cid::Ref<'_>,
        dcid: cid::Ref<'_>,
        out: &'storage mut Vec<u8>,
    ) -> Result<Option<Verified<'wire, 'storage>>, Fault> {
        out.clear();
        let wire = self.packet.bytes();
        if wire.len() == self.packet.end() + INTEGRITY_TAG_LEN
            || self.dcid() != dcid
            || self.scid() == odcid
        {
            return Ok(None);
        }
        let Some((header, tag)) = wire.split_last_chunk::<INTEGRITY_TAG_LEN>() else {
            unreachable!("retry")
        };
        let total = 1 + odcid.len() + header.len();
        out.write_slices([&[odcid.length().get()], odcid.into_slice(), header])
            .map_err(|error| Fault::Allocation {
                error,
                requested: total,
            })?;
        let key = Key::try_new().map_err(Fault::Crypto)?;
        let want = key.tag_from_aad(out).map_err(Fault::Crypto)?;
        if !bool::from(tag.ct_eq(&want[..])) {
            out.clear();
            return Ok(None);
        }
        let token = &header[self.packet.end()..];
        out.truncate(token.len());
        out.copy_from_slice(token);
        Ok(Some(Verified {
            scid: self.scid(),
            token: out.as_slice(),
        }))
    }
}

impl<'wire, 'storage> Verified<'wire, 'storage> {
    pub const fn scid(&self) -> cid::Ref<'wire> {
        self.scid
    }

    pub const fn token(&self) -> &'storage [u8] {
        self.token
    }
}

const _: () = assert!(usize::BITS >= 64);

pub(crate) const fn prefix_len(dcid_len: usize, scid_len: usize) -> usize {
    7 + dcid_len + scid_len
}

pub(crate) fn suffix(storage: Value<Vec<u8>>, start: usize) -> Value<Suffix> {
    let Ok(packet) = Suffix::try_bounded(storage, start) else {
        unreachable!("packet")
    };
    packet
}
