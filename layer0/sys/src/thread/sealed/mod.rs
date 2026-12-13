use std::mem;

use o3::mem::slot;

use crate::{
    Errno,
    kernel::{self, errno},
};

pub(super) mod workers;

pub(super) fn entropy<S: errno::Source + ?Sized, const N: usize>(
    bytes: &mut mem::MaybeUninit<[u8; N]>,
) -> Result<&mut [u8; N], Errno> {
    const { assert!(N <= 256) };
    let mut vacant = slot::Vacant::new(bytes);
    let filled = unsafe {
        let result = libc::getentropy(vacant.get_mut().as_mut_ptr().cast(), N);
        kernel::raw::Status::new(result).try_zero::<S, Errno>()?;
        slot::raw::Guard::assume_init(vacant)
    };
    Ok(filled.detach())
}
