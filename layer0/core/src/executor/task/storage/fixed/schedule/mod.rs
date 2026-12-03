use std::{marker, pin, ptr};

use o3::{
    base::{cell::region, marker::ThreadBound, num::Epoch},
    depot::{arena::slab::external, capacity},
    mem::Return,
};

use crate::{
    driver::schedule::{
        app,
        ready::task::{self, owner},
    },
    executor::task::{context::wake, storage::fixed::Id},
};

use ready::{Global, owned};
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
    pub(in crate::executor::task::storage) queue: queue::Owned<'d, Source>,
    domain: marker::PhantomData<(fn(&'d (), D) -> (&'d (), D), ThreadBound)>,
}

impl<'d, F, D, T: Copy, Source> Pool<'d, F, D, T, Source> {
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
    pub(in crate::executor::task::storage) slot:
        external::raw::Anchor<'a, raw::Node<'d, F, T>, Epoch>,
    pub(in crate::executor::task::storage) binding: task::raw::Root<'d>,
    pub(in crate::executor::task::storage) prepared: owned::Prepared<'a, 'd, Source>,
    pub(in crate::executor::task::storage) proof: region::Identity<'s>,
    pub(in crate::executor::task::storage) domain: marker::PhantomData<fn(D) -> D>,
}

impl<'a, 's, 'd, F, D, T: Copy, Source: 'a> Admission<'a, 's, 'd, F, D, T, Source> {
    pub fn insert(self, value: (F, T)) -> Id<'s, 'd, D, external::Key<Epoch>> {
        let (id, state) = self.install::<()>(value.0, value.1);
        Return::return_item(state, ());
        id
    }

    pub fn install<P: raw::Variant<F>>(
        mut self,
        value: P::Value,
        target: T,
    ) -> (
        Id<'s, 'd, D, external::Key<Epoch>>,
        raw::Record<'a, 'd, F, T, owned::Dequeued<'a, 'd, Source>, P>,
    ) {
        // SAFETY: this writes the complete selected value to this reservation.
        unsafe {
            raw::Node::field::<P>(self.slot.uninit().as_mut_ptr()).write(value);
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
        Id<'s, 'd, D, external::Key<Epoch>>,
        raw::Record<'a, 'd, F, T, owned::Dequeued<'a, 'd, Source>, P>,
    )
    where
        P: raw::Variant<F, Value = raw::Future<P, V, I>>,
        M: FnOnce(A) -> V,
    {
        // SAFETY: this reservation retains the original uninitialized Node allocation.
        let value = unsafe { raw::Node::field::<P>(self.slot.uninit().as_mut_ptr()) };
        // SAFETY: these are every field of P::Value in this unpublished slot.
        // The original maker runs once; publishing establishes the first pin.
        unsafe {
            ptr::addr_of_mut!((*value).future).write(maker(input));
            ptr::addr_of_mut!((*value).id).write(id);
            ptr::addr_of_mut!((*value).tag).write(tag);
            self.finish::<P>(target)
        }
    }

    // SAFETY: P::Value is fully initialized in this reservation's fiber field.
    unsafe fn finish<P: raw::Variant<F>>(
        mut self,
        target: T,
    ) -> (
        Id<'s, 'd, D, external::Key<Epoch>>,
        raw::Record<'a, 'd, F, T, owned::Dequeued<'a, 'd, Source>, P>,
    ) {
        let index = Global::from_slot(self.slot.index());
        let entry = self.slot.uninit().as_mut_ptr();
        // SAFETY: binding and target complete this same unpublished Node.
        unsafe {
            ptr::addr_of_mut!((*entry).binding).write(self.binding);
            ptr::addr_of_mut!((*entry).target).write(target);
        }
        // SAFETY: all fields of the original task are initialized.
        let (key, occupied) = unsafe { self.slot.publish() };
        let dequeued = self.prepared.attach(index);
        (Id::new(key, self.proof), unsafe {
            raw::Record::new(occupied, dequeued)
        })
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
        wake::RootWaker::from(entry.as_ref().project_ref().binding.parent()).wake();
        wake
    }
}

impl<'d, F, D, T: Copy, Source: Copy> Pool<'d, F, D, T, Source> {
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
                let index = match front {
                    owned::Front::Ready(entry) => entry.index,
                    owned::Front::Pending => {
                        let Some(index) = queue.slot.peek() else {
                            return Selection::Idle;
                        };
                        index
                    }
                };
                // SAFETY: the queue retains this storage's occupied front.
                let entry = unsafe { ready::raw::entry(slots, index) }.into_value();
                wake::RootWaker::from(entry.as_ref().project_ref().binding.parent()).wake();
                return Selection::Yielded;
            };
            let moved = queue.sync().map(|entry| entry.index);
            let dequeued = match front {
                owned::Front::Ready(entry) => Some(entry.dequeue()),
                owned::Front::Pending => queue.dequeue(scope),
            };
            if let Some(index) =
                moved.filter(|index| dequeued.as_ref().is_none_or(|next| next.index() != *index))
            {
                // SAFETY: ingress moved a live index within this storage's queue.
                let entry = unsafe { ready::raw::entry(slots.as_mut(), index) }.into_value();
                wake::RootWaker::from(entry.as_ref().project_ref().binding.parent()).wake();
            }
            if let Some(dequeued) = dequeued {
                // SAFETY: selection retains this storage's exact occupied queue index.
                let occupied = unsafe { ready::raw::entry(slots, dequeued.index()) };
                let state = unsafe { raw::Record::new(occupied, dequeued) };
                return Selection::Ready(raw::Item::new(state, work, permit));
            }
        }
    }
}
