use aws_lc_rs::{digest, hmac};
use o3::base::marker::ThreadBound;

#[derive(Debug)]
pub(in crate::security) struct Context {
    inner: hmac::Context,
    _bound: ThreadBound,
}

impl Context {
    pub(in crate::security) fn new(secret: &[u8; 32]) -> Self {
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        Self {
            inner: hmac::Context::with_key(&key),
            _bound: ThreadBound::NEW,
        }
    }

    pub(in crate::security) fn update(&mut self, bytes: &[u8]) {
        self.inner.update(bytes);
    }

    pub(in crate::security) fn finish<const N: usize>(self) -> [u8; N] {
        const { assert!(N <= digest::SHA256_OUTPUT_LEN, "tag") };
        prefix(self.inner.sign().as_ref())
    }
}

pub(in crate::security::crypto) fn hash(bytes: &[u8]) -> [u8; digest::SHA256_OUTPUT_LEN] {
    prefix(digest::digest(&digest::SHA256, bytes).as_ref())
}

fn prefix<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let Some(prefix) = bytes.first_chunk() else {
        unreachable!("digest")
    };
    *prefix
}
