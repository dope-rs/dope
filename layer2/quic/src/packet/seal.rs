use crate::{codec, packet};
use aws_lc_rs::{
    aead::{self, quic},
    error, hmac,
};

/// of a Retry (RFC 9001, 5.8)
const KEY: &[u8; 16] = b"\xbe\x0c\x69\x0b\x9f\x66\x57\x5a\x1d\x76\x6b\x54\xe3\x68\xc8\x4e";
const NONCE: &[u8; 12] = b"\x46\x15\x99\xd3\x5d\x63\x2b\xf2\x23\x98\x25\xbb";
/// of all Initial keys (RFC 9001, 5.2)
const SALT: &[u8; 20] =
    b"\x38\x76\x2c\xf7\xf5\x59\x34\xb3\x4d\x17\x9a\xe6\xa4\xc8\x0c\xad\xcc\xbb\x7f\x0a";

/// the packets of a server that has no connection for them, under keys that everybody knows
pub(crate) struct Seal {
    key: aead::LessSafeKey,
    salt: hmac::Key,
}

impl Seal {
    pub(crate) fn new() -> Result<Self, error::Unspecified> {
        let key = aead::UnboundKey::new(&aead::AES_128_GCM, KEY)?;
        Ok(Self {
            key: aead::LessSafeKey::new(key),
            salt: hmac::Key::new(hmac::HMAC_SHA256, SALT),
        })
    }

    fn tag(&self, bytes: &[u8]) -> Result<aead::Tag, error::Unspecified> {
        self.key.seal_in_place_separate_tag(
            aead::Nonce::assume_unique_for_key(*NONCE),
            aead::Aad::from(bytes),
            &mut [],
        )
    }

    pub(crate) fn write(
        &self,
        first: &packet::Cid,
        to: &packet::Cid,
        from: &packet::Cid,
        token: &[u8],
        out: &mut codec::Writer<'_>,
    ) -> Result<(), codec::Code> {
        let size = 7 + to.as_ref().len() + from.as_ref().len() + token.len();
        let mut bytes = pseudo(first, size);
        let start = bytes.len();
        bytes.extend_from_slice(&[0xff, 0, 0, 0, 1, to.len]);
        bytes.extend_from_slice(to.as_ref());
        bytes.push(from.len);
        bytes.extend_from_slice(from.as_ref());
        bytes.extend_from_slice(token);
        let tag = self.tag(&bytes).or(Err(codec::Code::Internal))?;
        out.put(&bytes[start..]).or(Err(codec::Code::Internal))?;
        out.put(tag.as_ref()).or(Err(codec::Code::Internal))
    }

    pub(crate) fn is_right(&self, first: &packet::Cid, packet: &[u8]) -> bool {
        use aws_lc_rs::constant_time::verify_slices_are_equal;
        let Some((body, tag)) = packet.split_last_chunk::<{ crate::packet::TAG }>() else {
            return false;
        };
        let mut bytes = pseudo(first, body.len());
        bytes.extend_from_slice(body);
        self.tag(&bytes)
            .and_then(|want| verify_slices_are_equal(want.as_ref(), tag))
            .is_ok()
    }

    /// our side's keys of the handshake for which `first` has knocked
    fn keys(
        &self,
        first: &packet::Cid,
    ) -> Result<(aead::LessSafeKey, aead::Nonce, quic::HeaderProtectionKey), error::Unspecified>
    {
        use aws_lc_rs::{
            aead::quic::AES_128,
            hmac::{Tag, sign},
        };
        let key = |secret: Tag| hmac::Key::new(hmac::HMAC_SHA256, secret.as_ref());
        let root = key(sign(&self.salt, first.as_ref()));
        let own = key(sign(&root, b"\0\x20\x0ftls13 server in\0\x01"));
        let seal = sign(&own, b"\0\x10\x0etls13 quic key\0\x01");
        let nonce = sign(&own, b"\0\x0c\x0dtls13 quic iv\0\x01");
        let mask = sign(&own, b"\0\x10\x0dtls13 quic hp\0\x01");
        let seal = aead::UnboundKey::new(&aead::AES_128_GCM, &seal.as_ref()[..16])?;
        Ok((
            aead::LessSafeKey::new(seal),
            aead::Nonce::try_assume_unique_for_key(&nonce.as_ref()[..12])?,
            quic::HeaderProtectionKey::new(&AES_128, &mask.as_ref()[..16])?,
        ))
    }

    /// refuses the handshake for which `first` has knocked; it names no ID of ours, nobody is behind it
    pub(crate) fn refuse(
        &self,
        first: &packet::Cid,
        to: &packet::Cid,
        page: &mut [u8],
    ) -> Option<usize> {
        use crate::packet::NUMBER;
        // no frame is to blame, and no words say why
        const CLOSE: [u8; 4] = [0x1c, codec::Code::Refused as u8, 0, 0];
        const LEFT: usize = NUMBER + CLOSE.len() + crate::packet::TAG;
        let mut out = codec::Writer::new(page);
        out.put(&[0xc3, 0, 0, 0, 1, to.len]).ok()?;
        out.put(to.as_ref()).ok()?;
        out.put(&[0, 0, LEFT as u8, 0, 0, 0, 0]).ok()?;
        let body = out.at();
        out.put(&CLOSE).ok()?;
        out.put(&[0; crate::packet::TAG]).ok()?;
        let size = out.at();

        let (key, nonce, mask) = self.keys(first).ok()?;
        let (head, rest) = page.get_mut(..size)?.split_at_mut(body);
        let (frame, tag) = rest.split_last_chunk_mut::<{ crate::packet::TAG }>()?;
        let seal = key.seal_in_place_separate_tag(nonce, aead::Aad::from(&*head), frame);
        tag.copy_from_slice(seal.ok()?.as_ref());
        let [low, bits @ ..] = mask.new_mask(&rest[..crate::packet::TAG]).ok()?;
        let (front, number) = head.split_last_chunk_mut::<NUMBER>()?;
        *front.first_mut()? ^= low & 0x0f;
        // of number 0 nothing is seen but its mask
        *number = bits;
        Some(size)
    }
}

fn pseudo(first: &packet::Cid, size: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(1 + first.as_ref().len() + size);
    bytes.push(first.len);
    bytes.extend_from_slice(first.as_ref());
    bytes
}
