//! Thread-owned SHA-256 through AWS-LC with native DIT disabled.
//! Enabling DIT requires a new audit of native HMAC extraction and HKDF expansion.

use aws_lc_rs::{error::Unspecified, hkdf, hmac};
use o3::base::marker::ThreadBound;
use zeroize::Zeroizing;

use crate::security::crypto::sealed::digests;

/// A SHA-256 pseudorandom key owned by its constructing thread.
#[derive(Debug)]
pub struct Prk {
    inner: hkdf::Prk,
    _bound: ThreadBound,
}

impl Prk {
    /// Extracts from a fixed-size secret; HMAC admits salts of any length.
    pub fn try_extract(salt: &[u8], secret: &[u8; 32]) -> Result<Self, Unspecified> {
        let key = hmac::Key::new(hmac::HMAC_SHA256, salt);
        let mut material = Zeroizing::new([0; 32]);
        hmac::sign_to_buffer(&key, secret, &mut material[..])?;
        Ok(Self {
            inner: hkdf::Prk::new_less_safe(hkdf::HKDF_SHA256, &material[..]),
            _bound: ThreadBound::NEW,
        })
    }

    /// Expands with the exact context bytes and a fixed 32-byte output.
    ///
    /// At most 80 context bytes keep the upstream concatenation on the stack.
    pub fn try_expand<const N: usize>(
        &self,
        info: &[u8; N],
        output: &mut [u8; 32],
    ) -> Result<(), Unspecified> {
        const { assert!(N <= 80, "info") };
        self.inner
            .expand(&[info.as_slice()], hkdf::HKDF_SHA256)?
            .fill(output)
    }
}

pub trait Digest {
    fn sha256(&self) -> [u8; 32];
}

impl Digest for [u8] {
    fn sha256(&self) -> [u8; 32] {
        digests::hash(self)
    }
}
