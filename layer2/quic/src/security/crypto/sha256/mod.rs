//! Thread-owned SHA-256 through AWS-LC with native DIT disabled.
//! Enabling DIT requires a new audit of native HMAC extraction and HKDF expansion.

mod sealed;

pub(in crate::security) use sealed::Context;
pub use sealed::prk::Prk;

pub trait Digest {
    fn sha256(&self) -> [u8; 32];
}

impl Digest for [u8] {
    fn sha256(&self) -> [u8; 32] {
        sealed::hash(self)
    }
}
