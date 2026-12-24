use crate::crypto::sealed::{self, hmac};
use aws_lc_rs::error;
use o3::proof::region;
use std::mem;

/// a SHA-256 digest
pub(crate) type Bytes = [u8; aws_lc_sys::SHA256_DIGEST_LENGTH as usize];

pub struct Sha1(mem::MaybeUninit<aws_lc_sys::SHA_CTX>, region::Inborn);

impl Sha1 {
    pub fn try_new() -> Result<Self, error::Unspecified> {
        let mut state = mem::MaybeUninit::uninit();
        // SAFETY: initialises the whole context, which nothing else refers to
        sealed::status(unsafe { aws_lc_sys::SHA1_Init(state.as_mut_ptr()) })?;
        Ok(Self(state, region::Inborn::NEW))
    }

    /// for public input only: the state is not wiped
    pub fn digest<const N: usize>(
        mut self,
        parts: [&[u8]; N],
    ) -> [u8; aws_lc_sys::SHA_DIGEST_LENGTH as usize] {
        let state = self.0.as_mut_ptr();
        let mut out = [0; aws_lc_sys::SHA_DIGEST_LENGTH as usize];
        // SAFETY: `try_new` initialised the state, each part has its length, `out` that of a digest
        unsafe {
            for part in parts {
                aws_lc_sys::SHA1_Update(state, part.as_ptr().cast(), part.len());
            }
            aws_lc_sys::SHA1_Final(out.as_mut_ptr(), state);
        }
        out
    }
}

pub struct Sha256(Slot<Self>);

impl Sha256 {
    pub fn hmac() -> hmac::Method {
        hmac::Method::new()
    }

    pub fn try_new() -> Result<Self, error::Unspecified> {
        let mut slot = Slot::EMPTY;
        // SAFETY: initialises the whole context, which nothing else refers to
        sealed::status(unsafe { aws_lc_sys::SHA256_Init(slot.0.as_mut_ptr()) })?;
        Ok(Self(slot))
    }

    pub fn start<'a>(&self, slot: &'a mut Slot<Self>) -> Digest<'a, Self> {
        slot.0 = self.0.0;
        Digest(slot)
    }

    pub fn digest(&self, data: impl AsRef<[u8]>) -> Bytes {
        let mut out = Bytes::default();
        self.write(data, &mut out);
        out
    }

    pub fn write(&self, data: impl AsRef<[u8]>, out: &mut Bytes) {
        let mut slot = Slot::EMPTY;
        let mut digest = self.start(&mut slot);
        digest.update(data);
        digest.write(out);
    }
}

pub trait Context {
    type Raw;
    const EMPTY: mem::MaybeUninit<Self::Raw>;
}

impl Context for Sha256 {
    type Raw = aws_lc_sys::SHA256_CTX;
    const EMPTY: mem::MaybeUninit<Self::Raw> = mem::MaybeUninit::uninit();
}

/// caller-provided state for a digest or an HMAC
pub struct Slot<C: Context>(pub(super) mem::MaybeUninit<C::Raw>, region::Inborn);

impl<C: Context> Slot<C> {
    pub const EMPTY: Self = Self(C::EMPTY, region::Inborn::NEW);
}

pub struct Digest<'a, C: Context>(pub(super) &'a mut Slot<C>);

impl<C: Context> Digest<'_, C> {
    pub(super) fn state(&mut self) -> *mut C::Raw {
        self.0.0.as_mut_ptr()
    }
}

impl<C: Context> Drop for Digest<'_, C> {
    fn drop(&mut self) {
        use crate::crypto::sealed::cleanse;
        cleanse(&mut self.0.0);
    }
}

impl Digest<'_, Sha256> {
    pub fn update(&mut self, data: impl AsRef<[u8]>) {
        let bytes = data.as_ref();
        // SAFETY: the context of a `Digest` is initialised, `bytes` has its length
        unsafe { aws_lc_sys::SHA256_Update(self.state(), bytes.as_ptr().cast(), bytes.len()) };
    }

    fn write(mut self, out: &mut Bytes) {
        // SAFETY: as in `update`, and `out` has the 32 bytes of a digest
        unsafe { aws_lc_sys::SHA256_Final(out.as_mut_ptr(), self.state()) };
    }

    pub fn finalize(self) -> Bytes {
        let mut out = Bytes::default();
        self.write(&mut out);
        out
    }
}
