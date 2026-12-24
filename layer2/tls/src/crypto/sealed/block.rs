use aws_lc_rs::{aead, error};

/// single-block AES
pub(crate) struct Block(aws_lc_sys::AES_KEY);

impl Block {
    pub(crate) fn new<const N: usize>(key: &[u8; N]) -> Result<Self, error::Unspecified> {
        const { assert!(N == 16 || N == 32) }
        let mut block = Self(aws_lc_sys::AES_KEY {
            rd_key: [0; 60],
            rounds: 0,
        });
        // SAFETY: `key` has N bytes, `block` is exclusive
        match unsafe { aws_lc_sys::AES_set_encrypt_key(key.as_ptr(), 8 * N as u32, &mut block.0) } {
            0 => Ok(block),
            _ => Err(error::Unspecified),
        }
    }

    pub(crate) fn mask(&self, sample: &[u8; aead::MAX_TAG_LEN]) -> [u8; aead::MAX_TAG_LEN] {
        let mut mask = [0; aead::MAX_TAG_LEN];
        // SAFETY: `new` set the key, both arrays hold one block
        unsafe { aws_lc_sys::AES_encrypt(sample.as_ptr(), mask.as_mut_ptr(), &self.0) };
        mask
    }
}

impl Drop for Block {
    fn drop(&mut self) {
        use zeroize::Zeroize;
        self.0.rd_key.zeroize();
    }
}
