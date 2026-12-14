use aws_lc_rs::error::Unspecified;
use o3::base::marker::ThreadBound;
use std::mem::MaybeUninit;
use zeroize::Zeroizing;

/// A SHA-256 pseudorandom key owned by its constructing thread.
#[derive(Debug)]
pub struct Prk {
    inner: Zeroizing<MaybeUninit<[u8; 32]>>,
    _bound: ThreadBound,
}

impl Prk {
    /// Extracts from a fixed-size secret; HMAC admits salts of any length.
    pub fn try_extract(salt: &[u8], secret: &[u8; 32]) -> Result<Self, Unspecified> {
        let mut material = Zeroizing::new(MaybeUninit::<[u8; 32]>::uninit());
        // SAFETY: SHA-256 writes exactly 32 bytes on success. Both inputs stay borrowed.
        let result = unsafe {
            aws_lc_sys::HKDF_extract(
                material.as_mut_ptr().cast(),
                &mut 0,
                aws_lc_sys::EVP_sha256(),
                secret.as_ptr(),
                secret.len(),
                salt.as_ptr(),
                salt.len(),
            )
        };
        if result != 1 {
            return Err(Unspecified);
        }
        Ok(Self {
            inner: Zeroizing::new(*material),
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
        // SAFETY: Only successful extraction constructs a key. Output is disjoint.
        let result = unsafe {
            aws_lc_sys::HKDF_expand(
                output.as_mut_ptr(),
                output.len(),
                aws_lc_sys::EVP_sha256(),
                self.inner.as_ptr().cast(),
                32,
                info.as_ptr(),
                N,
            )
        };
        if result != 1 {
            return Err(Unspecified);
        }
        Ok(())
    }
}
