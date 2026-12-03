use std::{iter, mem, ptr};

use o3::base::marker::ThreadBound;

use crate::{
    Errno,
    kernel::{self, errno},
};

pub mod signal;
pub mod timer;

pub mod affinity;
mod attrs;
pub mod raw;

pub use attrs::Attrs;

cfg_select! {
    target_arch = "aarch64" => {
        mod aarch64;
        use aarch64::crc32;
    }
    target_arch = "x86_64" => {
        mod x86_64;
        use x86_64::crc32;
    }
    _ => {
        mod scalar;
        use scalar::crc32;
    }
}

/// Smallest stack extent the C library accepts for one spawned thread.
pub const STACK_MIN: usize = libc::PTHREAD_STACK_MIN;

/// One joinable native thread, joined on drop by its creating thread.
#[repr(transparent)]
pub struct Handle(libc::pthread_t, ThreadBound);

impl Handle {
    /// Joins the uniquely owned thread from its creating thread.
    /// Native failure terminates before worker storage can be reclaimed.
    pub fn join(self) {
        drop(self);
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: successful spawn created this unique joinable handle, retained
        // by its creating thread. pthread_join returns zero or a positive error
        // code, which is checked before the owner can reclaim worker storage.
        if let Err(cause) = unsafe {
            kernel::raw::Status::new(libc::pthread_join(self.0, ptr::null_mut())).try_pthread()
        } {
            kernel::Fatal::Join(cause).terminate()
        }
    }
}

/// Native thread services and their backend-specific signal and timer owners.
pub trait Thread: errno::Source {
    type Cpus: DoubleEndedIterator<Item = affinity::raw::Cpu>
        + ExactSizeIterator
        + iter::FusedIterator;
    type Timer: crate::Timer;
    type Receiver: signal::raw::Receiver;

    fn current() -> Result<Self::Cpus, affinity::Error>;
    fn bind(cpu: affinity::raw::Cpu) -> Result<(), affinity::Error>;

    /// Returns whether the caller is the process's original thread.
    fn is_main() -> bool;

    /// Returns hardware admission, or None when the operating system must be queried.
    fn crc32() -> Option<bool> {
        crc32()
    }

    /// Initializes N caller-owned bytes from the operating system; N must not exceed 256.
    fn entropy<const N: usize>(
        bytes: &mut mem::MaybeUninit<[u8; N]>,
    ) -> Result<&mut [u8; N], Errno> {
        raw::entropy::<Self, N>(bytes)
    }
}
