use std::pin::Pin;

use o3::{
    base::num::Epoch,
    depot::{self, arena::slab::external, index::Initialized, queue::links},
};

use crate::driver::schedule::ready::task::topology;

/// # Safety
/// The index must retain an occupied admission to this exact storage's queue.
pub(in crate::executor::task::storage::fixed::schedule) unsafe fn entry<T>(
    slots: Pin<&mut external::Pinned<T, Epoch>>,
    index: links::Index,
) -> external::raw::Anchored<'_, T, Epoch> {
    unsafe { depot::raw::Proof::<_, Initialized<()>>::new((slots, index.raw())) }.into()
}

unsafe impl topology::raw::Index for links::Index {
    fn raw(self) -> u32 {
        links::Index::raw(self)
    }

    unsafe fn from_raw(raw: u32) -> Self {
        unsafe { depot::raw::Compact::from_raw(raw) }
    }
}
