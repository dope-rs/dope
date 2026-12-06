use std::num;

use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

/// # Safety
/// Copies preserve values. Entries are in 2..=32768; capacity <= `o3::buffer::bytes::bounded::MAX`.
/// The product of entry count and capacity is at most `isize::MAX`.
pub unsafe trait Layout: Copy {
    fn entries(self) -> num::NonZero<u16>;
    fn capacity(self) -> num::NonZero<u32>;
}

/// Exact bounded lengths carried by pending and completed receive owners.
///
/// # Safety
/// Conversions preserve the exact ABI-bounded count and nonzero capacity.
pub unsafe trait Extent {
    type Length: Copy
        + From<bounded::raw::U32<0, { MAX as u32 }>>
        + Into<bounded::raw::U32<0, { MAX as u32 }>>;
    type Capacity: Copy + Into<num::NonZero<u32>>;
}

/// A receive layout retaining its original capacity proof.
///
/// # Safety
/// `limit` must expose exactly the same capacity as `Layout::capacity`.
pub unsafe trait Receive: Layout {
    type Extent: Extent;

    fn limit(self) -> <Self::Extent as Extent>::Capacity;
}

/// Fixed receive storage used by native capability canaries.
/// # Safety
/// `LAYOUT` has two slots so that multishot probes exercise slot reuse.
pub unsafe trait Canary: Receive {
    const LAYOUT: Self;
}

/// Returns a receive slot to its original native storage owner.
pub trait Release<T> {
    /// # Safety
    /// The buffer is unique, has no live projections, and was issued by this owner.
    /// Retain that storage until the return is consumed or published.
    unsafe fn release(&mut self, buffer: T);
}
