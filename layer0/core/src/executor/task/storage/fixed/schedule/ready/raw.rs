use std::pin::Pin;

use o3::{
    base::num::Epoch,
    depot::{self, arena::slab::external, index::Initialized, queue::links},
};

use crate::{
    driver::schedule::ready::task::topology,
    executor::task::storage::{
        Scope,
        fixed::{
            Id,
            schedule::{self, Pool},
        },
    },
};

/// # Safety
/// The index must retain an occupied admission to this exact storage's queue.
pub(in crate::executor::task::storage::fixed::schedule) unsafe fn entry<T>(
    slots: Pin<&mut external::Pinned<T, Epoch>>,
    index: links::Index,
) -> external::raw::Anchored<'_, T, Epoch> {
    unsafe { depot::raw::Proof::<_, Initialized<()>>::new((slots, index.raw())) }.into()
}

// SAFETY: the proof retains this exact scope's occupied task and queue index.
unsafe impl<'loan, 's, 'd, F, D, T: Copy, Source>
    depot::raw::Project<&Id<'s, 'd, D, external::Key<Epoch>>>
    for Pin<&'loan mut Scope<'s, Pin<&mut Pool<'d, F, D, T, Source>>>>
{
    type Output =
        schedule::raw::Record<'loan, 'd, F, T, schedule::raw::Attached<'loan, 'd, Source>>;

    unsafe fn project(self, id: &Id<'s, 'd, D, external::Key<Epoch>>) -> Self::Output {
        let storage = self.get_mut().source.as_mut().project();
        // SAFETY: the same proof retains both the occupied allocation and queue index.
        unsafe {
            let slot =
                depot::raw::Proof::<_, Initialized<()>>::new((storage.slots, id.key.index()))
                    .into();
            schedule::raw::Record::attach(slot, storage.queue.into_ref())
        }
    }
}

unsafe impl topology::raw::Index for links::Index {
    fn raw(self) -> u32 {
        links::Index::raw(self)
    }

    unsafe fn from_raw(raw: u32) -> Self {
        unsafe { depot::raw::Compact::from_raw(raw) }
    }
}
