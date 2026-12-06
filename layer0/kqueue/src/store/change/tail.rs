use std::marker;

use dope_sys::{io::reactor::ready::RECEIPTS, table::change};

use crate::store::change::Changes;

#[must_use = "a successful kqueue submission must commit its changelist"]
#[repr(transparent)]
pub struct Tail<'a, S: change::raw::Slots>(pub(super) &'a mut Changes<S>);

/// A subslice retaining its original bounded changelist borrow.
pub(crate) struct Batch<'a, S: change::raw::Slots> {
    events: &'a mut [libc::kevent],
    slots: marker::PhantomData<fn() -> S>,
}

impl<S: change::raw::Slots> Tail<'_, S> {
    pub(crate) fn changes(&mut self) -> Batch<'_, S> {
        Batch::new(&mut self.0.staged)
    }

    /// There is at most one staged change per descriptor/filter. Partitioning
    /// those independent changes preserves the original membership commit proof.
    pub(crate) fn split(&mut self) -> (Batch<'_, S>, Batch<'_, S>) {
        let staged = self.0.staged.as_mut_slice();
        let mut deletes = 0;
        for index in self.0.first_delete..staged.len() {
            if staged[index].flags & libc::EV_DELETE != 0 {
                if index != deletes {
                    staged.swap(index, deletes);
                }
                deletes += 1;
            }
        }
        let (deletes, updates) = staged.split_at_mut(deletes);
        (Batch::new(deletes), Batch::new(updates))
    }
}

impl<'a, S: change::raw::Slots> Batch<'a, S> {
    fn new(events: &'a mut [libc::kevent]) -> Self {
        Self {
            events,
            slots: marker::PhantomData,
        }
    }

    pub(crate) fn receipts(self) -> impl Iterator<Item = Self> {
        self.events.chunks_mut(RECEIPTS).map(|events| {
            for event in &mut *events {
                event.flags |= libc::EV_RECEIPT;
            }
            Self::new(events)
        })
    }
}

impl<S: change::raw::Slots> change::Tail for Tail<'_, S> {
    fn as_mut_slice(&mut self) -> &mut [libc::kevent] {
        self.0.first_delete = 0;
        &mut self.0.staged
    }

    fn commit(self) {
        self.0.rows.remove(self.0.staged.len());
    }
}

// SAFETY: staging emits at most two changes per slot of the bounded table.
unsafe impl<S: change::raw::Slots> change::raw::Batch for Tail<'_, S> {
    type Event = libc::kevent;

    const MAX: usize = 2 * S::MAX;

    fn as_slice(&self) -> &[libc::kevent] {
        &self.0.staged
    }
}

// SAFETY: only subslices of the exclusively borrowed, bounded Tail are admitted.
unsafe impl<S: change::raw::Slots> change::raw::Batch for Batch<'_, S> {
    type Event = libc::kevent;

    const MAX: usize = 2 * S::MAX;

    fn as_slice(&self) -> &[libc::kevent] {
        self.events
    }
}
