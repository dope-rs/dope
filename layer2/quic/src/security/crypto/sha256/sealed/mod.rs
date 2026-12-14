use aws_lc_rs::digest;
use o3::base::marker::ThreadBound;
use std::{mem::MaybeUninit, ptr};

pub(super) mod prk;

#[derive(Debug)]
pub(in crate::security) struct Context<'a> {
    inner: &'a mut MaybeUninit<aws_lc_sys::HMAC_CTX>,
    _bound: ThreadBound,
}

impl<'a> Context<'a> {
    pub(in crate::security) fn new(
        inner: &'a mut MaybeUninit<aws_lc_sys::HMAC_CTX>,
        secret: &[u8; 32],
    ) -> Self {
        let ctx = inner.as_mut_ptr();
        // SAFETY: The exclusive slot stays in place through cleanup. Init consumes the key bytes.
        let result = unsafe {
            aws_lc_sys::HMAC_CTX_init(ctx);
            aws_lc_sys::HMAC_Init_ex(
                ctx,
                secret.as_ptr().cast(),
                secret.len(),
                aws_lc_sys::EVP_sha256(),
                ptr::null_mut(),
            )
        };
        if result != 1 {
            unreachable!("hmac")
        }
        Self {
            inner,
            _bound: ThreadBound::NEW,
        }
    }

    pub(in crate::security) fn update(&mut self, bytes: &[u8]) {
        // SAFETY: The active context consumes this slice before returning.
        if unsafe { aws_lc_sys::HMAC_Update(self.inner.as_mut_ptr(), bytes.as_ptr(), bytes.len()) }
            != 1
        {
            unreachable!("hmac")
        }
    }

    pub(in crate::security) fn finish<const N: usize>(self) -> [u8; N] {
        const { assert!(N <= digest::SHA256_OUTPUT_LEN, "tag") };
        let mut tag = [0; digest::SHA256_OUTPUT_LEN];
        // SAFETY: This consumes the active SHA-256 context with a full-size output.
        if unsafe { aws_lc_sys::HMAC_Final(self.inner.as_mut_ptr(), tag.as_mut_ptr(), &mut 0) } != 1
        {
            unreachable!("hmac")
        }
        prefix(&tag)
    }
}

impl Drop for Context<'_> {
    fn drop(&mut self) {
        // SAFETY: The initialized slot is exclusively borrowed until this cleanup.
        unsafe { aws_lc_sys::HMAC_CTX_cleanup(self.inner.as_mut_ptr()) }
    }
}

pub(super) fn hash(bytes: &[u8]) -> [u8; digest::SHA256_OUTPUT_LEN] {
    prefix(digest::digest(&digest::SHA256, bytes).as_ref())
}

fn prefix<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let Some(prefix) = bytes.first_chunk() else {
        unreachable!("digest")
    };
    *prefix
}
