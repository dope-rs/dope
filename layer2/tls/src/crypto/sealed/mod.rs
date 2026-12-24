use aws_lc_rs::error;
use std::mem;

pub(super) mod block;
pub(super) mod digest;
pub(super) mod gcm;
pub(super) mod hmac;
pub(super) mod homed;
pub(super) mod prk;

fn status(result: std::ffi::c_int) -> Result<(), error::Unspecified> {
    match result {
        1 => Ok(()),
        _ => Err(error::Unspecified),
    }
}

fn cleanse<T>(state: &mut mem::MaybeUninit<T>) {
    // SAFETY: overwrites one value through its only reference
    unsafe { aws_lc_sys::OPENSSL_cleanse(state.as_mut_ptr().cast(), size_of::<T>()) }
}
