use crate::{codec, packet};
use dope_tls::aws_lc_rs::{aead, error};

const KEY: &[u8; 16] = b"\xbe\x0c\x69\x0b\x9f\x66\x57\x5a\x1d\x76\x6b\x54\xe3\x68\xc8\x4e";
const NONCE: &[u8; 12] = b"\x46\x15\x99\xd3\x5d\x63\x2b\xf2\x23\x98\x25\xbb";

/// integrity tag of a Retry packet (RFC 9001, 5.8)
pub(crate) struct Seal(aead::LessSafeKey);

impl Seal {
    pub(crate) fn new() -> Result<Self, error::Unspecified> {
        use dope_tls::aws_lc_rs::aead::AES_128_GCM;
        let key = aead::UnboundKey::new(&AES_128_GCM, KEY)?;
        Ok(Self(aead::LessSafeKey::new(key)))
    }

    fn tag(&self, bytes: &[u8]) -> Result<aead::Tag, error::Unspecified> {
        self.0.seal_in_place_separate_tag(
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
        if token.is_empty() || out.room() < size + crate::packet::TAG {
            return Err(codec::Code::Internal);
        }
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
        use dope_tls::aws_lc_rs::constant_time::verify_slices_are_equal;
        let Some((body, tag)) = packet.split_last_chunk::<{ crate::packet::TAG }>() else {
            return false;
        };
        let mut bytes = pseudo(first, body.len());
        bytes.extend_from_slice(body);
        self.tag(&bytes)
            .and_then(|want| verify_slices_are_equal(want.as_ref(), tag))
            .is_ok()
    }
}

fn pseudo(first: &packet::Cid, size: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(1 + first.as_ref().len() + size);
    bytes.push(first.len);
    bytes.extend_from_slice(first.as_ref());
    bytes
}
