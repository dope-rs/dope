use std::pin::Pin;

use o3::{
    base::num::Epoch,
    depot::{self, arena::slab::external, index::Initialized, raw::Compact},
};

use crate::{
    core::driver::schedule::ready::task::topology,
    task::storage::{
        fixed::schedule::{Entry, Storage, ready::Global},
        scope::Scope,
    },
};

/// # Safety
/// The index must retain an occupied admission to this exact storage's queue.
pub(in crate::task::storage::fixed::schedule) unsafe fn entry<T>(
    slots: Pin<&mut external::Pinned<T, Epoch>>,
    index: Global,
) -> external::Anchored<'_, T, Epoch> {
    unsafe { depot::raw::Proof::<_, Initialized<()>>::new((slots, index.get() as u32)) }.into()
}

// SAFETY: the proof retains this exact scope's occupied task and queue index.
unsafe impl<'loan, 's, 'pool, 'd, F, D, T: Copy, Source> depot::raw::Project<Global>
    for Pin<&'loan mut Scope<'s, Pin<&'pool mut Storage<'d, F, D, T, Source>>>>
{
    type Output = Entry<'loan, 'd, F, T, Source>;

    unsafe fn project(self, index: Global) -> Self::Output {
        let storage = self.get_mut().source.as_mut().project();
        Entry {
            // SAFETY: the consumed proof names this same occupied queue index.
            occupied: unsafe { entry(storage.slots, index) },
            queue: storage.queue.into_ref(),
            index,
        }
    }
}

unsafe impl topology::raw::Index for Global {
    fn raw(self) -> u32 {
        self.0.raw()
    }

    unsafe fn from_raw(raw: u32) -> Self {
        Self(unsafe { Compact::from_raw(raw) })
    }
}
