use std::{marker, pin, ptr};

use o3::{
    base::{cell::region, marker::ThreadBound, num::Epoch},
    depot::{arena::slab::external, capacity},
};

use crate::{
    driver::schedule::ready::task::{self, owner},
    executor::task::context::wake,
    executor::task::storage::{
        fixed::{
            local, schedule,
            schedule::{
                queue,
                ready::{Global, owned},
                selected,
            },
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

impl<'d, F, T: Copy> Task<'d, F, T> {
    // SAFETY: the same original payload must discharge every F destruction
    // obligation; no value loan remains and binding stays initialized.
    pub(super) unsafe fn discard_field<U>(
        mut occupied: external::raw::Anchored<'_, Self, Epoch>,
        value: *mut U,
    ) {
        let task = occupied.as_mut_ptr();
        unsafe {
            value.drop_in_place();
            ptr::addr_of_mut!((*task).binding).drop_in_place();
            occupied.release();
        }
    }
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
    slot: external::raw::Anchor<'a, Task<'d, F, T>, Epoch>,
    binding: task::raw::Root<'d>,
    prepared: owned::Prepared<'a, 'd, Source>,
    proof: region::Identity<'s>,
    domain: marker::PhantomData<fn(D) -> D>,
}

impl<'a, 's, 'd, F, D, T: Copy, Source: 'a> Admission<'a, 's, 'd, F, D, T, Source> {
    pub fn insert(self, value: (F, T)) -> schedule::Id<'s, 'd, D> {
        let (id, state) = self.install::<()>(value.0, value.1);
        o3::mem::Return::return_item(state, ());
        id
    }

    pub fn install<P: selected::Variant<F>>(
        mut self,
        value: P::Value,
        target: T,
    ) -> (
        schedule::Id<'s, 'd, D>,
        selected::State<'a, 'd, F, T, Source, P>,
    ) {
        // SAFETY: this writes the complete selected value to this reservation.
        unsafe {
            self.as_mut_ptr::<P>().write(value);
            self.finish::<P>(target)
        }
    }

    pub fn start<P, V, I, A, M>(
        mut self,
        tag: P,
        maker: M,
        input: A,
        id: I,
        target: T,
    ) -> (
        schedule::Id<'s, 'd, D>,
        selected::State<'a, 'd, F, T, Source, P>,
    )
    where
        P: selected::Variant<F, Value = selected::Future<P, V, I>>,
        M: FnOnce(A) -> V,
    {
        let value = self.as_mut_ptr::<P>();
        // SAFETY: these are every field of P::Value in this unpublished slot.
        // The original maker runs once; publishing establishes the first pin.
        unsafe {
            ptr::addr_of_mut!((*value).future).write(maker(input));
            ptr::addr_of_mut!((*value).id).write(id);
            ptr::addr_of_mut!((*value).tag).write(tag);
            self.finish::<P>(target)
        }
    }

    fn as_mut_ptr<P: selected::Variant<F>>(&mut self) -> *mut P::Value {
        const {
            assert!(core::mem::size_of::<P::Value>() <= core::mem::size_of::<F>());
            assert!(core::mem::align_of::<F>() >= core::mem::align_of::<P::Value>());
        }
        let entry = self.slot.uninit().as_mut_ptr();
        // SAFETY: the original reservation exclusively owns the unpinned fiber field.
        unsafe { ptr::addr_of_mut!((*entry).fiber).cast::<P::Value>() }
    }

    // SAFETY: P::Value is fully initialized in this reservation's fiber field.
    unsafe fn finish<P: selected::Variant<F>>(
        mut self,
        target: T,
    ) -> (
        schedule::Id<'s, 'd, D>,
        selected::State<'a, 'd, F, T, Source, P>,
    ) {
        let index = Global::from_slot(self.slot.index());
        let entry = self.slot.uninit().as_mut_ptr();
        // SAFETY: binding and target complete this same unpublished Task.
        unsafe {
            ptr::addr_of_mut!((*entry).binding).write(self.binding);
            ptr::addr_of_mut!((*entry).target).write(target);
        }
        // SAFETY: all fields of the original task are initialized.
        let (key, occupied) = unsafe { self.slot.publish() };
        let dequeued = self.prepared.attach(index);
        (schedule::Id::new(key, self.proof), unsafe {
            selected::State::new(occupied, dequeued)
        })
    }
}

pub use super::selected::Entry;

impl<'s, 'a, 'd, F, D, T: Copy, Source> Scope<'s, pin::Pin<&'a mut Storage<'d, F, D, T, Source>>> {
    pub fn try_admit(
        &mut self,
        input: owner::Owner<Source>,
        parent: wake::RootWaker<'d>,
    ) -> Result<Admission<'_, 's, 'd, F, D, T, Source>, queue::Error<Source>> {
        Scope {
            source: self.source.as_mut(),
            proof: self.proof,
        }
        .into_admission(input, parent)
    }

    pub fn into_admission(
        self,
        input: owner::Owner<Source>,
        parent: wake::RootWaker<'d>,
    ) -> Result<Admission<'a, 's, 'd, F, D, T, Source>, queue::Error<Source>> {
        let storage = self.source.project();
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

    pub fn entry(&mut self, id: &schedule::Id<'s, 'd, D>) -> Option<Entry<'_, 'd, F, T, Source>> {
        let storage = self.source.as_mut().project();
        let occupied = storage.slots.try_occupied(id.key).ok()?;
        // SAFETY: the checked identity retains this allocation and queue index.
        Some(unsafe {
            Entry::new(
                occupied,
                selected::Attached {
                    queue: storage.queue.into_ref(),
                    index: Global::from_slot(id.key.index()),
                },
            )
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
