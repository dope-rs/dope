use o3::{base::num::bounded, depot};

use crate::reply::{Lane, LaneIndex, retain::{grant::payload, pool}, usage, usage::Footprint};

pub use crate::reply::{
    arena::state::{Entry, EntryKey, EntryTag, Index, Signal, order::{Queues, Slot as Order, Refund}},
    slot::{End, Failed},
};
pub use crate::reply::arena::state::Retired;

// SAFETY: both conversions preserve the same bounded lane value unchanged.
unsafe impl depot::raw::Compact for LaneIndex {
    const MAX: u32 = u32::MAX - 2;

    fn into_raw(self) -> u32 {
        self.get() as u32
    }

    unsafe fn from_raw(raw: u32) -> Self {
        // SAFETY: Compact requires raw within this exact inclusive bound.
        Self::from(unsafe { bounded::raw::u32(raw) })
    }
}

pub use crate::reply::retain::grant::payload::Failure as Amount;

impl<'s, 'd, D: Footprint, E, K> Lane<'s, 'd, D, E, K> {
    /// # Safety
    /// Consume one unchanged reservation from this lane exactly once.
    pub unsafe fn release_reserved(self, usage: usage::Usage) {
        unsafe { pool::Lane::new(self).release(payload::Failure::new(usage)) };
    }
}
