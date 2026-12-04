//! Thread-owned SHA-256 through AWS-LC with native DIT disabled.
//! Enabling DIT requires a new audit of native HMAC extraction and HKDF expansion.

use aws_lc_rs::{digest, error::Unspecified, hkdf, hmac};
use o3::base::marker::ThreadBound;
use zeroize::Zeroizing;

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
        let value = digest::digest(&digest::SHA256, self);
        // SAFETY: SHA256 initializes exactly 32 bytes in this still-owned digest.
        unsafe { value.as_ref().as_ptr().cast::<[u8; 32]>().read() }
    }
}
