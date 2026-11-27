use std::pin::Pin;

use o3::depot::{self, index::Initialized};

use crate::{
    abi,
    task::storage::{
        fixed::schedule::ready::Global,
        set::{Entry, Pool},
    },
};

/// # Safety
/// The scoped identity or paired live dequeue must retain this exact occupied slot.
pub(super) unsafe fn entry<'a, 'd, F: abi::Fiber<'d>, D>(
    slots: Pin<&'a mut Pool<'d, F, D>>,
    index: Global,
) -> Entry<'a, 'd, F, D> {
    // SAFETY: the exclusive owner loan retains occupancy and the admitted index range.
    unsafe { depot::raw::Proof::<_, Initialized<()>>::new((slots, index.get() as u32)) }.into()
}
