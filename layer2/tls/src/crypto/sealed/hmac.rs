use crate::crypto::sealed::digest;
use aws_lc_rs::error;
use o3::{proof::region, store::slot};
use std::{mem, ops, ptr};

pub enum Mac {}

impl digest::Context for Mac {
    type Raw = aws_lc_sys::HMAC_CTX;
    const EMPTY: mem::MaybeUninit<Self::Raw> = mem::MaybeUninit::zeroed();
}

/// HMAC-SHA-256
pub struct Method(pub(super) *const aws_lc_sys::EVP_MD, region::Inborn);

impl Method {
    pub(super) fn new() -> Self {
        // SAFETY: takes nothing, returns a static table
        let method = unsafe {
            use aws_lc_sys::EVP_sha256;
            EVP_sha256()
        };
        Self(method, region::Inborn::NEW)
    }

    fn try_set(
        &self,
        slot: &mut digest::Slot<Mac>,
        bytes: &[u8],
    ) -> Result<(), error::Unspecified> {
        use crate::crypto::sealed::status;
        let ctx = slot.0.as_mut_ptr();
        let input = bytes.as_ptr().cast();
        // SAFETY: `ctx` is zeroed or initialised, `input` has `bytes.len()` bytes, no engine is given
        status(unsafe {
            aws_lc_sys::HMAC_Init_ex(ctx, input, bytes.len(), self.0, ptr::null_mut())
        })
    }

    pub fn try_key(&self, bytes: &[u8]) -> Result<Key, error::Unspecified> {
        let mut key = Key::EMPTY;
        self.try_set(&mut key.0, bytes)?;
        Ok(key)
    }

    pub fn install<'a, const N: usize>(
        &self,
        dst: slot::Vacant<'a, [Key; N]>,
        material: [&[u8]; N],
    ) -> Result<&'a [Key; N], error::Unspecified> {
        use std::iter::zip;
        let mut keys = dst.insert([Key::EMPTY; N]);
        for (key, bytes) in zip(keys.get_mut(), material) {
            if let Err(error) = self.try_set(&mut key.0, bytes) {
                keys.clear();
                return Err(error);
            }
        }
        Ok(keys.into_mut())
    }

    pub fn try_sign(
        &self,
        bytes: &[u8],
        [(first, left), (second, right)]: [(&[u8], &mut zeroize::Zeroizing<digest::Bytes>); 2],
    ) -> Result<(), error::Unspecified> {
        let mut slot = digest::Slot::EMPTY;
        let state = digest::Digest(&mut slot);
        self.try_set(state.0, bytes)?;
        let mut mac = Hmac(state);
        mac.update(first);
        let mut mac = mac.write(left).restart();
        mac.update(second);
        mac.finish(right);
        Ok(())
    }
}

/// a prepared HMAC key
pub struct Key(digest::Slot<Mac>);

impl Key {
    const EMPTY: Self = Self(digest::Slot::EMPTY);

    pub fn start<'a>(&self, slot: &'a mut digest::Slot<Mac>) -> Hmac<'a> {
        // SAFETY: a `Key` is always initialised, the slot is zeroed or initialised
        unsafe { aws_lc_sys::HMAC_CTX_copy_ex(slot.0.as_mut_ptr(), self.0.0.as_ptr()) };
        Hmac(digest::Digest(slot))
    }

    /// returns `body` if `tag` is its HMAC
    pub fn try_body<B: ops::Deref<Target = [u8]>>(
        &self,
        body: B,
        tag: &digest::Bytes,
    ) -> Result<B, error::Unspecified> {
        use aws_lc_rs::constant_time::verify_slices_are_equal;
        let mut slot = digest::Slot::EMPTY;
        let mut mac = self.start(&mut slot);
        mac.update(&body);
        verify_slices_are_equal(&mac.tag()[..], tag)?;
        Ok(body)
    }
}

impl Drop for Key {
    fn drop(&mut self) {
        use crate::crypto::sealed::cleanse;
        cleanse(&mut self.0.0);
    }
}

/// an HMAC in progress
pub struct Hmac<'a>(digest::Digest<'a, Mac>);

/// a finished HMAC, ready to restart with the same key
pub(in crate::crypto) struct Final<'a>(Hmac<'a>);

impl<'a> Final<'a> {
    pub(in crate::crypto) fn restart(self) -> Hmac<'a> {
        let mut mac = self.0;
        // SAFETY: after `HMAC_Final` a null key and method start again with the same key
        unsafe {
            use std::ptr::null;
            aws_lc_sys::HMAC_Init_ex(mac.0.state(), null(), 0, null(), ptr::null_mut());
        }
        mac
    }
}

impl<'a> Hmac<'a> {
    pub fn update(&mut self, bytes: &[u8]) {
        // SAFETY: `start` or `try_set` initialised the context, `bytes` has its length
        unsafe { aws_lc_sys::HMAC_Update(self.0.state(), bytes.as_ptr(), bytes.len()) };
    }

    pub(in crate::crypto) fn write(
        mut self,
        tag: &mut zeroize::Zeroizing<digest::Bytes>,
    ) -> Final<'a> {
        // SAFETY: as in `update`, `tag` has room for the digest, the length may be null
        unsafe {
            aws_lc_sys::HMAC_Final(self.0.state(), tag.as_mut().as_mut_ptr(), ptr::null_mut());
        }
        Final(self)
    }

    pub fn first(mut self, out: &mut zeroize::Zeroizing<digest::Bytes>) {
        self.update(&1u32.to_be_bytes());
        self.finish(out);
    }

    pub fn finish(self, tag: &mut zeroize::Zeroizing<digest::Bytes>) {
        drop(self.write(tag));
    }

    fn tag(self) -> zeroize::Zeroizing<digest::Bytes> {
        let mut tag = zeroize::Zeroizing::new(digest::Bytes::default());
        self.finish(&mut tag);
        tag
    }

    pub fn prefix<const N: usize>(self) -> zeroize::Zeroizing<[u8; N]> {
        const { assert!(N > 0 && N <= size_of::<digest::Bytes>(), "tag") };
        zeroize::Zeroizing::new(self.tag().as_ref().as_chunks::<N>().0[0])
    }
}
