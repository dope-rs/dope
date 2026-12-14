use o3::depot;
use std::marker;

use crate::{reactor::ready::RECEIPTS, table::change};

use crate::store::change::Changes;

#[must_use = "a successful kqueue submission must commit its changelist"]
#[repr(transparent)]
pub struct Tail<'a, S: change::Slots, const SPLIT: bool = false>(pub(super) &'a mut Changes<S>);

/// A subslice retaining its original bounded changelist borrow.
pub(crate) struct Batch<'a, S: change::Slots> {
    events: &'a mut [libc::kevent],
    slots: marker::PhantomData<fn() -> S>,
}

impl<S: change::Slots> Tail<'_, S> {
    pub(crate) fn changes(&mut self) -> Batch<'_, S> {
        Batch::new(self.as_mut_slice())
    }

    pub fn as_mut_slice(&mut self) -> &mut [libc::kevent] {
        &mut self.0.staged
    }
}

impl<S: change::Slots> Tail<'_, S, true> {
    /// There is at most one staged change per descriptor/filter. Partitioning
    /// those independent changes preserves the original membership commit proof.
    pub(crate) fn split(&mut self) -> (Batch<'_, S>, Batch<'_, S>) {
        let (deletes, updates) = self.0.staged.split_at_mut(self.0.deletes);
        (Batch::new(deletes), Batch::new(updates))
    }
}

impl<'a, S: change::Slots> Batch<'a, S> {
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

impl<S: change::Slots, const SPLIT: bool> Tail<'_, S, SPLIT> {
    pub fn commit(self) {
        self.0.rows.remove(self.0.staged.len());
    }
}

impl<S: change::Slots> change::Batch for Tail<'_, S> {
    type Event = libc::kevent;

    const MAX: usize = 2 * <S::Capacity as depot::raw::Compact>::MAX as usize;

    fn as_slice(&self) -> &[libc::kevent] {
        &self.0.staged
    }
}

impl<S: change::Slots> change::Batch for Batch<'_, S> {
    type Event = libc::kevent;

    const MAX: usize = 2 * <S::Capacity as depot::raw::Compact>::MAX as usize;

    fn as_slice(&self) -> &[libc::kevent] {
        self.events
    }
}
