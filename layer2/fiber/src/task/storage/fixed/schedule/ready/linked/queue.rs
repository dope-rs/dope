use core::{marker, pin};

use o3::base::marker::ThreadBound;

use crate::{
    core::driver::schedule::ready::task::{self, topology},
    task::storage::fixed::schedule::{
        queue::{Backend, Disposition},
        ready::{
            Global,
            linked::{Dequeued, Drain, Entry, State},
        },
    },
};

#[pin_project::pin_project(!Unpin)]
pub struct Queue<'d> {
    state: State,
    #[pin]
    slot: topology::Slot<'d, Global>,
    thread: marker::PhantomData<ThreadBound>,
}

impl<'d> Queue<'d> {
    pub(in crate::task::storage::fixed::schedule) fn new() -> Self {
        Self {
            state: State::new(),
            slot: topology::Slot::new(),
            thread: marker::PhantomData,
        }
    }

    pub(in crate::task::storage::fixed::schedule) fn detach(
        self: pin::Pin<&Self>,
        entry: pin::Pin<&Entry>,
    ) {
        self.state.store.detach(entry);
    }

    /// The plane retains the exact resident; a duplicate wake preserves its FIFO position.
    #[inline]
    pub(in crate::task::storage::fixed::schedule) fn merge(
        self: pin::Pin<&Self>,
        entry: pin::Pin<&Entry>,
    ) {
        if !entry.is_queued() {
            self.state.enqueue(entry);
        }
    }

    pub(in crate::task::storage::fixed::schedule) fn snapshot(
        self: pin::Pin<&Self>,
    ) -> Option<Drain<'_, 'd>> {
        if self.state.is_empty() && self.slot.is_empty() {
            return None;
        }
        Some(Drain::new(self, self.state.start()))
    }

    pub(in crate::task::storage::fixed::schedule) const fn state(&self) -> &State {
        &self.state
    }

    pub(in crate::task::storage::fixed::schedule) const fn slot(
        &self,
    ) -> &topology::Slot<'d, Global> {
        &self.slot
    }
}

impl<'d> Backend<'d> for Queue<'d> {
    type Error = task::Error;
    type Input = ();
    type Entry = Entry;
    type Prepared<'a>
        = pin::Pin<&'a Self>
    where
        Self: 'a;
    type Dequeued<'a>
        = Dequeued<'a, 'd>
    where
        Self: 'a;

    fn index(dequeued: &Self::Dequeued<'_>) -> Global {
        dequeued.index
    }
    fn entry(index: Global) -> Entry {
        Entry::new(index)
    }

    fn try_prepare<'a>(
        self: pin::Pin<&'a Self>,
        index: Global,
        (): Self::Input,
        parent: task::Parent<'d>,
    ) -> Result<(topology::Edge<'a, 'd, Global>, Self::Prepared<'a>), task::Error> {
        let edge = self.get_ref().slot.try_attach(parent, index)?;
        Ok((edge, self))
    }

    fn admit<'a>(prepared: Self::Prepared<'a>, _: Global, entry: pin::Pin<&'a Entry>) {
        prepared.state().enqueue(entry);
    }

    fn commit(dequeued: Self::Dequeued<'_>, entry: pin::Pin<&Entry>, next: Disposition) {
        match next {
            Disposition::Ready => dequeued.enqueue(entry),
            Disposition::Idle | Disposition::Complete => {}
        }
    }

    fn detach(self: pin::Pin<&Self>, _: Global, entry: pin::Pin<&Entry>) {
        self.detach(entry);
    }
}
