use std::{mem, ptr};

/// Exact eight-byte identity accepted from every kernel bit pattern.
///
/// # Safety
/// The type has no padding, is eight bytes, and admits every bit pattern.
pub unsafe trait Token: Copy + Eq {
    fn encode(self) -> u64 {
        const { assert!(mem::size_of::<Self>() == mem::size_of::<u64>()) };
        const { assert!(mem::align_of::<Self>() <= mem::align_of::<u64>()) };
        // SAFETY: the trait contract proves the source is eight initialized bytes.
        unsafe { ptr::from_ref(&self).cast::<u64>().read_unaligned() }
    }

    fn decode(raw: u64) -> Self {
        const { assert!(mem::size_of::<Self>() == mem::size_of::<u64>()) };
        const { assert!(mem::align_of::<Self>() <= mem::align_of::<u64>()) };
        // SAFETY: the trait contract admits every 64-bit representation.
        unsafe { ptr::from_ref(&raw).cast::<Self>().read_unaligned() }
    }
}
