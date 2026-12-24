use crate::{crypto, record};
use aws_lc_rs::{aead, error};
use rustls::crypto::cipher;
use std::{num, ops};

const REST: u64 = 64;

/// record layout: size of the explicit nonce, and whether the type follows the text
#[derive(Clone, Copy)]
struct Form {
    lead: u8,
    is_13: bool,
}

/// a sealing key; AES reads the text from several slices
enum Key {
    Gcm(crypto::Gcm),
    Cha(Box<aead::LessSafeKey>),
}

struct Count {
    iv: crypto::Iv,
    next: u64,
}

pub(crate) struct Seal {
    cipher: Key,
    count: Count,
    last: u64,
    form: Form,
}

pub(crate) struct Open {
    key: Box<aead::LessSafeKey>,
    count: Count,
    /// body length of a partly received record
    due: Option<num::NonZeroU16>,
    form: Form,
}

pub(crate) struct Opened {
    pub(crate) kind: u8,
    pub(crate) text: ops::Range<usize>,
    pub(crate) size: usize,
}

#[cold]
fn broken() -> ! {
    use dope_sys::kernel::raw::Native;
    Native::invalid(format_args!("TLS record"))
}

#[cold]
fn mac<E>(_: E) -> record::Breach {
    record::Breach::new(
        rustls::AlertDescription::BadRecordMac,
        rustls::Error::DecryptError,
    )
}

#[cold]
fn order(cause: impl Into<rustls::Error>) -> record::Breach {
    record::Breach::new(rustls::AlertDescription::UnexpectedMessage, cause)
}

#[cold]
fn padded(text: &[u8]) -> Result<usize, record::Breach> {
    let (_, blocks) = text.as_rchunks::<16>();
    let is_zero = |block: &&[u8; 16]| u128::from_ne_bytes(**block) == 0;
    let zeros = 16 * blocks.iter().rev().take_while(is_zero).count();
    let last = text[..text.len() - zeros]
        .iter()
        .rposition(|&byte| byte != 0);
    last.ok_or_else(|| {
        use rustls::PeerMisbehaved;
        order(PeerMisbehaved::IllegalTlsInnerPlaintext)
    })
}

fn wrong<E>(_: E) -> rustls::Error {
    rustls::Error::EncryptError
}

fn head(kind: u8, size: usize) -> [u8; record::HEAD] {
    let [high, low] = (size as u16).to_be_bytes();
    [kind, 3, 3, high, low]
}

fn label(number: u64, kind: u8, size: usize) -> [u8; record::LEAD + record::HEAD] {
    let mut label = [0; record::LEAD + record::HEAD];
    label[..record::LEAD].copy_from_slice(&number.to_be_bytes());
    label[record::LEAD..].copy_from_slice(&head(kind, size));
    label
}

fn gcm<const N: usize>(key: &cipher::AeadKey) -> Result<Key, rustls::Error> {
    let key = key.as_ref().try_into().map_err(wrong)?;
    crypto::Gcm::new::<N>(key).map(Key::Gcm).map_err(wrong)
}

fn whole(
    suite: &'static aead::Algorithm,
    key: &cipher::AeadKey,
) -> Result<Box<aead::LessSafeKey>, rustls::Error> {
    let key = aead::UnboundKey::new(suite, key.as_ref()).map_err(wrong)?;
    Ok(aead::LessSafeKey::new(key).into())
}

fn none() -> rustls::Error {
    rustls::Error::General("cipher without a key".into())
}

impl Key {
    fn new(
        secrets: &rustls::ConnectionTrafficSecrets,
    ) -> Result<(Self, &cipher::Iv), rustls::Error> {
        Ok(match secrets {
            rustls::ConnectionTrafficSecrets::Aes128Gcm { key, iv } => (gcm::<16>(key)?, iv),
            rustls::ConnectionTrafficSecrets::Aes256Gcm { key, iv } => (gcm::<32>(key)?, iv),
            rustls::ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
                (Self::Cha(whole(&aead::CHACHA20_POLY1305, key)?), iv)
            }
            _ => return Err(none()),
        })
    }
}

impl Form {
    fn new(version: rustls::ProtocolVersion, secrets: &rustls::ConnectionTrafficSecrets) -> Self {
        let is_13 = version == rustls::ProtocolVersion::TLSv1_3;
        let is_plain = matches!(
            secrets,
            rustls::ConnectionTrafficSecrets::Chacha20Poly1305 { .. }
        );
        Self {
            lead: if is_13 || is_plain {
                0
            } else {
                record::LEAD as u8
            },
            is_13,
        }
    }

    const fn lead(self) -> usize {
        self.lead as usize
    }

    const fn tail(self) -> usize {
        self.is_13 as usize + record::TAG
    }
}

impl Count {
    fn new(next: u64, iv: &cipher::Iv) -> Self {
        Self {
            iv: iv.into(),
            next,
        }
    }

    fn nonce(&mut self) -> (u64, [u8; aead::NONCE_LEN]) {
        let number = self.next;
        self.next += 1;
        (number, self.iv.at(number))
    }
}

impl Seal {
    pub(crate) fn new(
        version: rustls::ProtocolVersion,
        limit: u64,
        (next, secrets): (u64, rustls::ConnectionTrafficSecrets),
    ) -> Result<Self, rustls::Error> {
        let (cipher, iv) = Key::new(&secrets)?;
        Ok(Self {
            cipher,
            count: Count::new(next, iv),
            last: limit.saturating_sub(REST),
            form: Form::new(version, &secrets),
        })
    }

    pub(crate) const fn lead(&self) -> usize {
        self.form.lead()
    }

    /// overhead of a record
    pub(crate) const fn around(&self) -> usize {
        record::HEAD + self.form.lead() + self.form.tail()
    }

    pub(crate) const fn is_spent(&self) -> bool {
        self.count.next >= self.last
    }

    pub(crate) const fn expire(&mut self) {
        self.last = 0;
    }

    /// `place` is the whole record with the text in it, except `parts`
    pub(crate) fn seal<'a>(
        &mut self,
        kind: rustls::ContentType,
        place: &mut [u8],
        parts: impl Iterator<Item = (usize, &'a [u8])>,
    ) {
        let Some((first, body)) = place.split_first_chunk_mut() else {
            broken()
        };
        let rest = body.len();
        let Some((text, tag)) = body.split_last_chunk_mut::<{ record::TAG }>() else {
            broken()
        };
        let (number, nonce) = self.count.nonce();
        let (front, text) = text.split_at_mut(self.form.lead());
        let old;
        let label = if self.form.is_13 {
            *first = head(record::DATA, rest);
            if let Some(last) = text.last_mut() {
                *last = kind.into();
            }
            &first[..]
        } else {
            *first = head(kind.into(), rest);
            front.copy_from_slice(&nonce[aead::NONCE_LEN - front.len()..]);
            old = label(number, kind.into(), text.len());
            &old
        };
        let done = match &mut self.cipher {
            Key::Gcm(gcm) => gather(gcm, (&nonce, label), text, parts, tag),
            Key::Cha(key) => {
                for (at, part) in parts {
                    text[at..][..part.len()].copy_from_slice(part);
                }
                let nonce = aead::Nonce::assume_unique_for_key(nonce);
                key.seal_in_place_scatter(nonce, aead::Aad::from(label), text, &[], tag)
            }
        };
        if done.is_err() {
            broken()
        }
    }
}

fn gather<'a>(
    gcm: &mut crypto::Gcm,
    (nonce, label): (&[u8; aead::NONCE_LEN], &[u8]),
    text: &mut [u8],
    parts: impl Iterator<Item = (usize, &'a [u8])>,
    tag: &mut [u8; record::TAG],
) -> Result<(), error::Unspecified> {
    let mut run = gcm.start(nonce, label)?;
    let mut rest = text;
    let mut done = 0;
    for (at, part) in parts {
        let (here, next) = rest.split_at_mut(at - done);
        let (place, next) = next.split_at_mut(part.len());
        run.here(here)?;
        run.over(part, place)?;
        done = at + part.len();
        rest = next;
    }
    run.here(rest)?;
    run.end(tag)
}

impl Open {
    pub(crate) fn new(
        version: rustls::ProtocolVersion,
        (next, secrets): (u64, rustls::ConnectionTrafficSecrets),
    ) -> Result<Self, rustls::Error> {
        use aws_lc_rs::aead::{AES_128_GCM, AES_256_GCM};
        let (suite, key, iv) = match &secrets {
            rustls::ConnectionTrafficSecrets::Aes128Gcm { key, iv } => (&AES_128_GCM, key, iv),
            rustls::ConnectionTrafficSecrets::Aes256Gcm { key, iv } => (&AES_256_GCM, key, iv),
            rustls::ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
                (&aead::CHACHA20_POLY1305, key, iv)
            }
            _ => return Err(none()),
        };
        Ok(Self {
            key: whole(suite, key)?,
            count: Count::new(next, iv),
            due: None,
            form: Form::new(version, &secrets),
        })
    }

    /// checks a header, returns the body length
    fn judge(
        &self,
        &[kind, major, minor, high, low]: &[u8; record::HEAD],
    ) -> Result<num::NonZeroU16, record::Breach> {
        use crate::record::PLAIN;
        use rustls::InvalidMessage;
        let Form { lead, is_13 } = self.form;
        let size = u16::from_be_bytes([high, low]);
        let least = u16::from(lead) + record::TAG as u16;
        let is_known = if is_13 {
            kind == record::DATA
        } else {
            (21..=record::DATA).contains(&kind)
        };
        if !is_known {
            return Err(order(InvalidMessage::InvalidContentType));
        }
        if !is_13 && (major, minor) != (3, 3) {
            return Err(record::Breach::new(
                rustls::AlertDescription::ProtocolVersion,
                InvalidMessage::UnknownProtocolVersion,
            ));
        }
        if size > least + PLAIN as u16 + u16::from(is_13) {
            return Err(record::Breach::new(
                rustls::AlertDescription::RecordOverflow,
                rustls::Error::PeerSentOversizedRecord,
            ));
        }
        num::NonZeroU16::new(size)
            .filter(|size| size.get() >= least)
            .ok_or(())
            .map_err(mac)
    }

    pub(crate) fn next(&mut self, bytes: &mut [u8]) -> Result<Option<Opened>, record::Breach> {
        let Some((first, rest)) = bytes.split_first_chunk_mut::<{ record::HEAD }>() else {
            return Ok(None);
        };
        let due = match self.due {
            Some(due) => due,
            None => self.judge(first)?,
        };
        let size = usize::from(due.get());
        let body = rest.get_mut(..size);
        let Some((body, tag)) =
            body.and_then(|body| body.split_last_chunk_mut::<{ record::TAG }>())
        else {
            self.due = Some(due);
            return Ok(None);
        };
        self.due = None;
        let (number, mut nonce) = self.count.nonce();
        let (lead, text) = body.split_at_mut(self.form.lead());
        let old;
        let label = if self.form.is_13 {
            &first[..]
        } else {
            if !lead.is_empty() {
                nonce[aead::NONCE_LEN - lead.len()..].copy_from_slice(lead);
            }
            old = label(number, first[0], text.len());
            &old
        };
        let nonce = aead::Nonce::assume_unique_for_key(nonce);
        self.key
            .open_in_place_separate_tag(nonce, aead::Aad::from(label), tag, text)
            .map_err(mac)?;
        let from = record::HEAD + lead.len();
        let (kind, count) = match &*text {
            text if !self.form.is_13 => (first[0], text.len()),
            [text @ .., kind] if *kind != 0 => (*kind, text.len()),
            text => {
                let last = padded(text)?;
                (text[last], last)
            }
        };
        Ok(Some(Opened {
            kind,
            text: from..from + count,
            size: record::HEAD + size,
        }))
    }
}
