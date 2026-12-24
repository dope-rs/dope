use aws_lc_rs::aead;
use rustls::crypto::cipher;

/// a cipher's IV as two words, combined with a record or packet number into a nonce
pub(crate) struct Iv(zeroize::Zeroizing<(u64, u32)>);

impl Iv {
    pub(crate) fn at(&self, number: u64) -> [u8; aead::NONCE_LEN] {
        let (high, low) = *self.0;
        let mut nonce = [0; aead::NONCE_LEN];
        let (one, two) = nonce.split_at_mut(size_of::<u64>());
        one.copy_from_slice(&(high ^ number >> 32).to_be_bytes());
        two.copy_from_slice(&(low ^ number as u32).to_be_bytes());
        nonce
    }
}

impl From<&cipher::Iv> for Iv {
    fn from(iv: &cipher::Iv) -> Self {
        let mut words = zeroize::Zeroizing::new((0, 0));
        if let Some((high, low)) = iv.as_ref().split_first_chunk() {
            words.0 = u64::from_be_bytes(*high);
            words.1 = low
                .iter()
                .fold(0, |word, byte| word << 8 | u32::from(*byte));
        }
        Self(words)
    }
}
