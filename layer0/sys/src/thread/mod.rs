use std::{iter, mem};

use crate::{Errno, kernel::errno};

mod sealed;
pub mod signal;
pub mod timer;

pub use sealed::workers::{Builder, Entry, Error, Finished, Join, Slot, Workers};

pub mod affinity;
pub mod raw;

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

/// Native thread services and their backend-specific signal and timer owners.
pub trait Thread: errno::Source {
    type Cpus: DoubleEndedIterator<Item = affinity::raw::Cpu>
        + ExactSizeIterator
        + iter::FusedIterator;
    type Timer: crate::Timer;
    type Receiver: signal::Receiver;

    fn current() -> Result<Self::Cpus, affinity::Error>;
    fn bind(cpu: affinity::raw::Cpu) -> Result<(), affinity::Error>;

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
