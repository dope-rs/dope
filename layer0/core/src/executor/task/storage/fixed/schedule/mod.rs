use std::{marker, pin};

use o3::{
    base::{marker::ThreadBound, num::Epoch},
    depot::{arena::slab::external, capacity},
};

use crate::driver::schedule::{app, ready::task::owner};

use ready::owned;
use result::Selection;

pub mod queue;
pub mod raw;
pub mod ready;
pub mod result;

#[pin_project::pin_project(!Unpin)]
pub struct Pool<'d, F, D, T: Copy = (), Source = T> {
    #[pin]
    pub(in crate::executor::task::storage) slots: external::Pinned<raw::Node<'d, F, T>, Epoch>,
    #[pin]
    pub(in crate::executor::task::storage) queue: owned::Queue<'d, Source>,
    domain: marker::PhantomData<(fn(&'d (), D) -> (&'d (), D), ThreadBound)>,
}

impl<'d, F, D, T: Copy, Source> Pool<'d, F, D, T, Source> {
    pub fn try_owned(
        count: capacity::Count,
        owners: owner::Capacity,
    ) -> Result<Self, queue::PrepareError> {
        Ok(Self {
            slots: external::Pinned::try_new(count).map_err(queue::PrepareError::Routes)?,
            queue: owned::Queue::try_new(count, owners).map_err(queue::PrepareError::Queue)?,
            domain: marker::PhantomData,
        })
    }

    pub fn owners(self: pin::Pin<&Self>) -> pin::Pin<&owned::Queue<'d, Source>> {
        self.project_ref().queue
    }
}

impl<'d, F, D, T: Copy, Source: Copy> Pool<'d, F, D, T, Source> {
    pub fn wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Source>) {
        let _ = self.try_wake(scope);
    }

    pub fn try_wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Source>) -> queue::Wake {
        let storage = self.project();
        let Some((index, wake)) = storage.queue.into_ref().front(scope) else {
            return queue::Wake::Idle;
        };
        // SAFETY: the private queue front retains this storage's occupied task.
        let entry = unsafe { ready::raw::entry(storage.slots, index) }.into_value();
        entry.binding.parent().wake();
        wake
    }

    pub fn select<'plane, 'turn>(
        self: pin::Pin<&'plane mut Self>,
        scope: owner::Scope<Source>,
        work: app::Work<'turn, 'd>,
    ) -> Selection<'plane, 'turn, 'd, F, T, Source> {
        let storage = self.project();
        let mut slots = storage.slots;
        let queue = storage.queue.into_ref();
        loop {
            let Some(front) = queue.front_entry(scope) else {
                return Selection::Idle;
            };
            let Some(permit) = work.permit() else {
                let Some((index, _)) = front.target(&queue.slot) else {
                    return Selection::Idle;
                };
                // SAFETY: the queue retains this storage's occupied front.
                let entry = unsafe { ready::raw::entry(slots, index) }.into_value();
                entry.binding.parent().wake();
                return Selection::Yielded;
            };
            let moved = queue.sync();
            let dequeued = match front {
                owned::Front::Ready(entry) => Some(entry.dequeue()),
                owned::Front::Pending => queue.dequeue(scope),
            };
            if let Some(index) =
                moved.filter(|index| dequeued.as_ref().is_none_or(|next| next.index() != *index))
            {
                // SAFETY: ingress moved a live index within this storage's queue.
                let entry = unsafe { ready::raw::entry(slots.as_mut(), index) }.into_value();
                entry.binding.parent().wake();
            }
            if let Some(dequeued) = dequeued {
                // SAFETY: selection retains this storage's exact occupied queue index.
                let state = unsafe {
                    raw::Record::new(ready::raw::entry(slots, dequeued.index()), dequeued)
                };
                return Selection::Ready(raw::Item::new(state, work, permit));
            }
        }
    }
}
