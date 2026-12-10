use std::{marker, pin};

use o3::{
    base::{cell::region, num::Epoch},
    depot::{self, arena::slab::external, capacity, index::Initialized},
};

use crate::{
    driver::schedule::{
        app,
        ready::task::{self, owner},
    },
    executor::task::{
        context::wake,
        storage::{
            Scope,
            fixed::{
                self, Id,
                schedule::{
                    self, queue,
                    ready::{self, owned},
                    result::Selection,
                },
            },
        },
    },
};

#[pin_project::pin_project(!Unpin)]
pub struct Pool<'d, F, D, T: Copy = (), Source = T> {
    #[pin]
    slots: external::Pinned<schedule::raw::Node<'d, F, T>, Epoch>,
    #[pin]
    queue: owned::Queue<'d, Source>,
    domain: fixed::Marker<'d, D>,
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

    pub(in crate::executor::task::storage) fn admit<'a, 's>(
        self: pin::Pin<&'a mut Self>,
        proof: region::Identity<'s>,
        input: owner::Owner<Source>,
        parent: wake::RootWaker<'d>,
    ) -> Result<schedule::raw::Admission<'a, 's, 'd, F, D, T, Source>, queue::Error<Source>> {
        let storage = self.project();
        let slot = storage.slots.try_grant()?;
        let index = slot.index();
        let parent: wake::Waker<'d> = parent.into();
        let admit = parent.0.try_admit().map_err(queue::Error::Task)?;
        let (edge, prepared) = storage
            .queue
            .into_ref()
            .try_prepare(index, input, parent.0)?;
        // SAFETY: admission and edge retain the same original parent.
        let binding = unsafe { task::raw::Root::bind(admit, edge) };
        Ok(schedule::raw::Admission {
            slot,
            binding,
            prepared,
            proof,
            domain: marker::PhantomData,
        })
    }

    pub(in crate::executor::task::storage) fn record(
        self: pin::Pin<&mut Self>,
        key: external::Key<Epoch>,
    ) -> Option<schedule::raw::Record<'_, 'd, F, T, schedule::raw::Attached<'_, 'd, Source>>> {
        let storage = self.project();
        let occupied = storage.slots.try_occupied(key).ok()?;
        // SAFETY: the checked identity retains this allocation and queue index.
        Some(unsafe { schedule::raw::Record::attach(occupied, storage.queue.into_ref()) })
    }

    pub fn owners(self: pin::Pin<&Self>) -> pin::Pin<&owned::Queue<'d, Source>> {
        self.project_ref().queue
    }
}

// SAFETY: the proof retains this exact scope's occupied task and queue index.
unsafe impl<'loan, 's, 'd, F, D, T: Copy, Source>
    depot::raw::Project<&Id<'s, 'd, D, external::Key<Epoch>>>
    for pin::Pin<&'loan mut Scope<'s, pin::Pin<&mut Pool<'d, F, D, T, Source>>>>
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
            let (wake, dequeued) = queue.dequeue(front, scope);
            if let Some(index) = wake {
                // SAFETY: ingress moved a live index within this storage's queue.
                let entry = unsafe { ready::raw::entry(slots.as_mut(), index) }.into_value();
                entry.binding.parent().wake();
            }
            if let Some(dequeued) = dequeued {
                // SAFETY: selection retains this storage's exact occupied queue index.
                let state = unsafe {
                    schedule::raw::Record::new(ready::raw::entry(slots, dequeued.index()), dequeued)
                };
                return Selection::Ready(schedule::raw::Item::new(state, work, permit));
            }
        }
    }
}
