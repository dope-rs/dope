use std::pin::Pin;

use o3::{
    base::num::Epoch,
    depot::{self, arena::slab::external, index::Initialized},
};

use crate::{
    driver::schedule::ready::task::topology,
    executor::task::storage::{
        Scope,
        fixed::schedule::{self, Pool, ready::Global},
    },
};

/// # Safety
/// The index must retain an occupied admission to this exact storage's queue.
pub(in crate::executor::task::storage::fixed::schedule) unsafe fn entry<T>(
    slots: Pin<&mut external::Pinned<T, Epoch>>,
    index: Global,
) -> external::raw::Anchored<'_, T, Epoch> {
    unsafe { depot::raw::Proof::<_, Initialized<()>>::new((slots, index.get() as u32)) }.into()
}

// SAFETY: the proof retains this exact scope's occupied task and queue index.
unsafe impl<'loan, 's, 'pool, 'd, F, D, T: Copy, Source> depot::raw::Project<Global>
    for Pin<&'loan mut Scope<'s, Pin<&'pool mut Pool<'d, F, D, T, Source>>>>
{
    type Output =
        schedule::raw::Record<'loan, 'd, F, T, schedule::raw::Attached<'loan, 'd, Source>>;

    unsafe fn project(self, index: Global) -> Self::Output {
        let storage = self.get_mut().source.as_mut().project();
        // SAFETY: the same proof retains both the occupied allocation and queue index.
        unsafe {
            schedule::raw::Record::new(
                entry(storage.slots, index),
                schedule::raw::Attached {
                    queue: storage.queue.into_ref(),
                    index,
                },
            )
        }
    }
}

unsafe impl topology::raw::Index for Global {
    fn raw(self) -> u32 {
        self.0.raw()
    }

    unsafe fn from_raw(raw: u32) -> Self {
        Self(unsafe { depot::raw::Compact::from_raw(raw) })
    }
}
