use std::{mem, num::NonZero};

use o3::{base::marker::ThreadBound, mem::slot};

use crate::{
    Errno,
    kernel::{self, errno},
    thread::{self, sealed::workers},
};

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

/// Successful native join of the worker owned by the consumed handle.
pub struct Ended(pub(super) ThreadBound);

pub(super) struct Frame<I, F>(I, F);

impl<I, F> Frame<I, F> {
    pub(super) fn parts(self) -> (I, F) {
        (self.0, self.1)
    }
}

impl Ended {
    /// # Safety
    /// Admit this task for one execution, retain its external loans through join,
    /// and use the returned authority only for this task's generation.
    pub unsafe fn stage<I: Send, R: Send, S>(
        input: I,
        stack: NonZero<usize>,
        entry: impl FnOnce(I) -> (R, S),
    ) -> Result<(Ended, (R, S)), (thread::Error, I)> {
        workers::stage(Frame(input, entry), stack)
    }
}
