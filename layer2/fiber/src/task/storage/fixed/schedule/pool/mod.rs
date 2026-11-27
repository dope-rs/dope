use std::{marker, pin, ptr};

use o3::{
    base::{cell::region, marker::ThreadBound, num::Epoch},
    depot::{arena::slab::external, capacity},
};

use crate::{
    context::wake,
    core::driver::schedule::ready::task::{self, owner},
    task::storage::{
        fixed::{
            local, schedule,
            schedule::{queue, ready::{Global, owned}},
        },
        scope::Scope,
    },
};

#[pin_project::pin_project]
pub(super) struct Task<'d, F, T: Copy> {
    #[pin]
    pub(super) fiber: F,
    pub(super) binding: task::raw::Root<'d>,
    pub(super) target: T,
}

pub(super) type Slots<'d, F, T> = external::Pinned<Task<'d, F, T>, Epoch>;

#[pin_project::pin_project(!Unpin)]
pub struct Storage<'d, F, D, T: Copy = (), Source = T> {
    #[pin]
    pub(super) slots: Slots<'d, F, T>,
    #[pin]
    pub(super) queue: queue::Owned<'d, Source>,
    domain: marker::PhantomData<(fn(&'d (), D) -> (&'d (), D), ThreadBound)>,
}

impl<'d, F, D, T: Copy, Source> Storage<'d, F, D, T, Source> {
    pub fn try_owned(
        count: capacity::Count,
        owners: owner::Capacity,
    ) -> Result<Self, queue::PrepareError> {
        Ok(Self {
            slots: external::Pinned::try_new(count).map_err(queue::PrepareError::Routes)?,
            queue: queue::Owned::try_new(count, owners).map_err(queue::PrepareError::Queue)?,
            domain: marker::PhantomData,
        })
    }

    pub fn owners(self: pin::Pin<&Self>) -> pin::Pin<&queue::Owned<'d, Source>> {
        self.project_ref().queue
    }
}

#[must_use = "an admission reserves one task until insertion or drop"]
pub struct Admission<'a, 's, 'd, F, D, T: Copy, Source> {
    slot: external::Anchor<'a, Task<'d, F, T>, Epoch>,
    binding: task::raw::Root<'d>,
    prepared: owned::Prepared<'a, 'd, Source>,
    proof: region::Identity<'s>,
    domain: marker::PhantomData<fn(D) -> D>,
}

impl<'s, 'd, F, D, T: Copy, Source> Admission<'_, 's, 'd, F, D, T, Source> {
    pub fn insert(mut self, (fiber, target): (F, T)) -> schedule::Id<'s, 'd, D> {
        let parent = wake::RootWaker::from(self.binding.parent());
        let index = Global::from_slot(self.slot.index());
        let entry = self.slot.uninit().as_mut_ptr();
        // SAFETY: this reservation owns the exact unpublished task. Every
        // field is initialized once without a call or exit before publication.
        unsafe {
            ptr::addr_of_mut!((*entry).fiber).write(fiber);
            ptr::addr_of_mut!((*entry).binding).write(self.binding);
            ptr::addr_of_mut!((*entry).target).write(target);
        }
        // SAFETY: all fields of this same reserved task are initialized.
        let (key, _) = unsafe { self.slot.assume_init() };
        self.prepared.attach(index).enqueue();
        parent.wake();
        schedule::Id::new(key, self.proof)
    }
}

pub struct Entry<'a, 'd, F, T: Copy, Source> {
    pub(super) occupied: external::Anchored<'a, Task<'d, F, T>, Epoch>,
    pub(super) queue: pin::Pin<&'a queue::Owned<'d, Source>>,
    pub(super) index: Global,
}

impl<'d, F, T: Copy, Source> Entry<'_, 'd, F, T, Source> {
    pub fn value(&mut self) -> pin::Pin<&mut F> {
        self.occupied.value().project().fiber
    }

    pub fn target(&mut self) -> &mut T {
        self.occupied.value().project().target
    }

    pub fn discard(mut self) -> T {
        let target = *self.occupied.value().project().target;
        self.queue.detach(self.index);
        self.occupied.discard();
        target
    }

    pub fn wake(mut self) {
        let entry = self.occupied.value();
        wake::Waker::from_parent(entry.project().binding.poll().1).wake();
    }
}

impl<'s, 'a, 'd, F, D, T: Copy, Source>
    Scope<'s, pin::Pin<&'a mut Storage<'d, F, D, T, Source>>>
{
    pub fn try_admit(
        &mut self,
        input: owner::Owner<Source>,
        parent: wake::RootWaker<'d>,
    ) -> Result<Admission<'_, 's, 'd, F, D, T, Source>, queue::Error<Source>> {
        let storage = self.source.as_mut().project();
        let slot = storage.slots.try_grant().map_err(|_| {
            queue::Error::Task(task::Error::Capacity {
                requested: std::num::NonZero::<usize>::MIN,
                available: 0,
            })
        })?;
        let index = Global::from_slot(slot.index());
        let parent: wake::Waker<'d> = parent.into();
        let admit = parent.0.try_admit().map_err(queue::Error::Task)?;
        let (edge, prepared) = storage
            .queue
            .into_ref()
            .try_prepare(index, input, parent.0)?;
        // SAFETY: admission and edge retain the same original parent.
        let binding = unsafe { task::raw::Root::bind(admit, edge) };
        Ok(Admission {
            slot,
            binding,
            prepared,
            proof: self.proof,
            domain: marker::PhantomData,
        })
    }

    pub fn entry(
        &mut self,
        id: &schedule::Id<'s, 'd, D>,
    ) -> Option<Entry<'_, 'd, F, T, Source>> {
        let storage = self.source.as_mut().project();
        Some(Entry {
            occupied: storage.slots.try_occupied(id.key).ok()?,
            queue: storage.queue.into_ref(),
            index: Global::from_slot(id.key.index()),
        })
    }

    pub fn remove(&mut self, id: schedule::Id<'s, 'd, D>) -> local::Removal {
        match self.entry(&id) {
            Some(entry) => {
                entry.discard();
                local::Removal::Removed
            }
            None => local::Removal::Absent,
        }
    }
}
