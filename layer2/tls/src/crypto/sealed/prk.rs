use crate::crypto::sealed::{self, digest, hmac};
use aws_lc_rs::error;

/// an HKDF pseudorandom key
pub struct Prk {
    bytes: zeroize::Zeroizing<digest::Bytes>,
    md: hmac::Method,
}

impl Prk {
    pub fn try_extract(salt: &[u8], secret: &[u8]) -> Result<Self, error::Unspecified> {
        let mut key = Self {
            bytes: zeroize::Zeroizing::new(digest::Bytes::default()),
            md: hmac::Method::new(),
        };
        // SAFETY: 32 bytes of output, both inputs with their lengths
        sealed::status(unsafe {
            aws_lc_sys::HKDF_extract(
                key.bytes.as_mut_ptr(),
                &mut 0,
                key.md.0,
                secret.as_ptr(),
                secret.len(),
                salt.as_ptr(),
                salt.len(),
            )
        })?;
        Ok(key)
    }

    pub fn try_expand<const N: usize, const M: usize>(
        &self,
        info: &[u8; N],
        output: &mut [u8; M],
    ) -> Result<(), error::Unspecified> {
        const { assert!(N <= 80 && M <= 255 * size_of::<digest::Bytes>(), "hkdf") };
        // SAFETY: at most 255 blocks by the assertion, all three slices with their lengths
        sealed::status(unsafe {
            aws_lc_sys::HKDF_expand(
                output.as_mut_ptr(),
                M,
                self.md.0,
                self.bytes.as_ptr(),
                self.bytes.len(),
                info.as_ptr(),
                N,
            )
        })
    }
}
