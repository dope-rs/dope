use crate::common::rfc;
use dope_tls::rustls::{self, quic};

pub(crate) const TAG: usize = 16;

/// a decrypted packet
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Open {
    pub(crate) first: u8,
    pub(crate) number: u64,
    pub(crate) frames: Vec<u8>,
}

/// protects a packet (RFC 9001, 5), its number in `width` bytes
pub(crate) fn seal(
    (header, packet): (
        &(impl quic::HeaderProtectionKey + ?Sized),
        &(impl quic::PacketKey + ?Sized),
    ),
    mut page: Vec<u8>,
    (number, width): (u64, usize),
    frames: &[u8],
) -> Vec<u8> {
    let at = page.len();
    let body = at + width;
    page[0] |= width as u8 - 1;
    page.extend_from_slice(&number.to_be_bytes()[8 - width..]);
    page.extend_from_slice(frames);
    let (head, rest) = page.split_at_mut(body);
    let tag = packet.encrypt_in_place(number, head, rest).expect("seal");
    page.extend_from_slice(tag.as_ref());
    let (head, rest) = page.split_at_mut(at);
    let (low, sample) = rest.split_at_mut(4);
    header
        .encrypt_in_place(&sample[..TAG], &mut head[0], &mut low[..width])
        .expect("mask");
    page
}

/// decodes a truncated packet number (RFC 9000, A.3)
fn number(low: u64, width: usize, next: u64) -> u64 {
    let window = 1 << (8 * width);
    let near = next / window * window + low;
    let all = [near.checked_sub(window), Some(near), Some(near + window)];
    let near = all.into_iter().flatten();
    near.min_by_key(|number| number.abs_diff(next))
        .expect("one")
}

/// decrypts a packet whose number starts at `at`, `None` on failure
pub(crate) fn open(
    (header, packet): (
        &(impl quic::HeaderProtectionKey + ?Sized),
        &(impl quic::PacketKey + ?Sized),
    ),
    page: &[u8],
    at: usize,
    next: u64,
) -> Option<Open> {
    let mut page = page.to_vec();
    let (head, rest) = page.split_at_mut(at);
    let (low, sample) = rest.split_at_mut_checked(4)?;
    let sample = sample.get(..TAG)?;
    header.decrypt_in_place(sample, &mut head[0], low).ok()?;
    let first = head[0];
    let width = usize::from(first & 3) + 1;
    let low = low[..width].iter();
    let low = low.fold(0, |all, byte| all << 8 | u64::from(*byte));
    let number = number(low, width, next);
    let (head, rest) = page.split_at_mut(at + width);
    let frames = packet.decrypt_in_place(number, head, rest).ok()?.to_vec();
    Some(Open {
        first,
        number,
        frames,
    })
}

/// integrity tag of a Retry (RFC 9001, 5.8)
pub(crate) fn tag(first: &rfc::Cid, retry: &[u8]) -> [u8; TAG] {
    use dope_tls::aws_lc_rs::aead::{self, AES_128_GCM, LessSafeKey};
    const KEY: [u8; 16] = 0xbe0c690b9f66575a1d766b54e368c84e_u128.to_be_bytes();
    const NONCE: [u8; 12] = *b"\x46\x15\x99\xd3\x5d\x63\x2b\xf2\x23\x98\x25\xbb";
    let key = aead::UnboundKey::new(&AES_128_GCM, &KEY).expect("key");
    let nonce = aead::Nonce::assume_unique_for_key(NONCE);
    let id = first.as_ref();
    let bytes = [&[id.len() as u8], id, retry].concat();
    let tag = LessSafeKey::new(key)
        .seal_in_place_separate_tag(nonce, aead::Aad::from(bytes), &mut [])
        .expect("tag");
    *tag.as_ref().first_chunk().expect("16 bytes")
}

/// reset token of an ID: HKDF over secret and host, then HMAC, all SHA-256
pub(crate) fn reset(secret: &[u8], host: &str, id: &rfc::Cid) -> [u8; TAG] {
    use dope_tls::aws_lc_rs::hmac;
    let mac = |key: &[u8], bytes: &[u8]| {
        use dope_tls::aws_lc_rs::hmac::{HMAC_SHA256, sign};
        let key = hmac::Key::new(HMAC_SHA256, key);
        sign(&key, bytes).as_ref().to_vec()
    };
    let key = mac(&mac(host.as_bytes(), secret), b"dope quic reset\x01");
    *mac(&key, id.as_ref()).first_chunk().expect("16 bytes")
}

/// the Initial keys (RFC 9001, 5.2)
pub(crate) fn first(to: &rfc::Cid, side: rustls::Side) -> quic::Keys {
    use dope_tls::rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;
    let suite = TLS13_AES_128_GCM_SHA256.tls13().expect("TLS 1.3");
    let suite = suite.quic_suite().expect("QUIC");
    suite.keys(to.as_ref(), side, quic::Version::V1)
}

/// the 1-RTT keys, updated by the test or after ours (RFC 9001, 6)
pub(crate) struct Cipher {
    pub(crate) local: quic::DirectionalKeys,
    remote: quic::DirectionalKeys,
    past: Option<quic::PacketKeySet>,
    later: quic::Secrets,
    pub(crate) phase: u8,
}

impl Cipher {
    pub(crate) fn new(keys: quic::Keys, later: quic::Secrets) -> Self {
        Self {
            local: keys.local,
            remote: keys.remote,
            past: None,
            later,
            phase: 0,
        }
    }

    /// updates the keys of both directions
    pub(crate) fn turn(&mut self) {
        use std::mem::replace;
        let next = self.later.next_packet_keys();
        self.past = Some(quic::PacketKeySet {
            local: replace(&mut self.local.packet, next.local),
            remote: replace(&mut self.remote.packet, next.remote),
        });
        self.phase ^= 4;
    }

    pub(crate) fn seal(
        &self,
        head: Vec<u8>,
        number: (u64, usize),
        frames: &[u8],
        is_past: bool,
    ) -> Vec<u8> {
        let (key, phase) = match &self.past {
            Some(past) if is_past => (&past.local, self.phase ^ 4),
            _ => (&self.local.packet, self.phase),
        };
        let mut head = head;
        head[0] ^= phase;
        seal((&*self.local.header, &**key), head, number, frames)
    }

    pub(crate) fn open(&mut self, page: &[u8], at: usize, next: u64) -> Option<Open> {
        let header = &*self.remote.header;
        let got = open((header, &*self.remote.packet), page, at, next);
        if got.is_some() {
            return got;
        }
        if let Some(past) = &self.past
            && let Some(got) = open((header, &*past.remote), page, at, next)
        {
            assert_eq!(got.first & 4, self.phase ^ 4, "the phase of the older keys");
            return Some(got);
        }
        let later = self.later.clone().next_packet_keys();
        let got = open((header, &*later.remote), page, at, next)?;
        assert_eq!(got.first & 4, self.phase ^ 4, "the phase of the next keys");
        self.turn();
        Some(got)
    }
}
