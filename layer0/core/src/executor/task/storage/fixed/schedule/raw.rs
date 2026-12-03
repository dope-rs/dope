use std::{
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit, align_of, size_of},
    pin, ptr,
};

use o3::{
    base::num::Epoch,
    depot::{self, arena::slab::external, index::Initialized},
    mem::{Lease, Return, lease, slot},
};

use crate::{
    driver::{
        self,
        schedule::{
            app,
            ready::task::{self, owner},
        },
    },
    executor::task::context::{self, wake},
    executor::task::storage::fixed::schedule::{
        queue,
        ready::{Global, owned},
    },
};

#[pin_project::pin_project]
pub(in crate::executor::task::storage) struct Node<'d, F, T: Copy> {
    #[pin]
    pub(super) fiber: F,
    pub(super) binding: task::raw::Root<'d>,
    pub(super) target: T,
}

impl<'d, F, T: Copy> Node<'d, F, T> {
    // SAFETY: node addresses this exclusive original allocation, initialized or vacant.
    pub(super) unsafe fn field<P: Variant<F>>(node: *mut Self) -> *mut P::Value {
        const {
            assert!(size_of::<P::Value>() <= size_of::<F>());
            assert!(align_of::<F>() >= align_of::<P::Value>());
        }
        // SAFETY: the allocation retains the complete original F extent.
        unsafe { ptr::addr_of_mut!((*node).fiber).cast() }
    }
}

/// Value is this initialized F variant at the same base. Its discriminant and
/// safe field mutations preserve F validity. It owns every selected destructor
/// and preserves all structural pinning obligations.
pub unsafe trait Variant<F> {
    type Value;
}
unsafe impl<F> Variant<F> for () {
    type Value = F;
}

#[pin_project::pin_project]
#[repr(C)]
pub struct Future<Tag, F, Id> {
    pub tag: Tag,
    #[pin]
    pub future: F,
    pub id: Id,
}

pub trait Placement<'a, 'd> {
    type Source: 'a;
    fn queue(&self) -> pin::Pin<&'a queue::Owned<'d, Self::Source>>;
    fn detach(self);
    fn park(self) -> Attached<'a, 'd, Self::Source>;
}

/// Existing entry metadata: a resident borrow does not dequeue runnable work.
pub struct Attached<'a, 'd, Source> {
    pub(in crate::executor::task::storage) queue: pin::Pin<&'a queue::Owned<'d, Source>>,
    pub(in crate::executor::task::storage) index: Global,
}
impl<'a, 'd, Source: 'a> Placement<'a, 'd> for Attached<'a, 'd, Source> {
    type Source = Source;
    fn queue(&self) -> pin::Pin<&'a queue::Owned<'d, Source>> {
        self.queue
    }
    fn detach(self) {
        self.queue.detach(self.index);
    }
    fn park(self) -> Self {
        self
    }
}

/// The same initialized task allocation with its actual queue custody.
pub struct Record<'a, 'd, F, T: Copy, Q: Placement<'a, 'd>, P: Variant<F> = ()> {
    occupied: external::raw::Anchored<'a, Node<'d, F, T>, Epoch>,
    place: Q,
    projection: PhantomData<fn() -> P>,
}
type State<'a, 'd, F, T, Source, P = ()> = Record<'a, 'd, F, T, owned::Dequeued<'a, 'd, Source>, P>;
type Entry<'a, 'd, F, T, Source, P = ()> = Record<'a, 'd, F, T, Attached<'a, 'd, Source>, P>;

pub struct Vacant<'a, 'd, F, T: Copy, Q: Placement<'a, 'd>> {
    occupied: ManuallyDrop<external::raw::Anchored<'a, Node<'d, F, T>, Epoch>>,
    place: ManuallyDrop<Q>,
}

#[must_use = "dropping a selected task returns it to the ready set"]
pub struct Item<'plane, 'turn, 'd, F, T: Copy, Source: 'plane = T, P: Variant<F> = ()> {
    state: Lease<State<'plane, 'd, F, T, Source, P>, lease::Open>,
    work: app::Work<'turn, 'd>,
    permit: app::Permit<'turn, 'd>,
}

impl<'plane, 'turn, 'd, F, T: Copy, Source: 'plane, P: Variant<F>>
    Item<'plane, 'turn, 'd, F, T, Source, P>
{
    pub(super) fn new(
        state: State<'plane, 'd, F, T, Source, P>,
        work: app::Work<'turn, 'd>,
        permit: app::Permit<'turn, 'd>,
    ) -> Self {
        Self {
            state: Lease::open(state, ()),
            work,
            permit,
        }
    }

    pub fn target(&mut self) -> T {
        *self.state.parts_mut().0.target()
    }

    pub fn value(&mut self) -> pin::Pin<&mut P::Value> {
        self.state.parts_mut().0.value()
    }

    /// # Safety
    /// Q names the selected, initialized variant in this exact pinned task.
    pub unsafe fn project<Q: Variant<F>>(self) -> Item<'plane, 'turn, 'd, F, T, Source, Q> {
        let Self {
            state,
            work,
            permit,
        } = self;
        let state = unsafe { state.into_parts().0.project::<Q>() };
        Item::new(state, work, permit)
    }

    pub fn into_parts<'call>(
        self,
        driver: &'call mut driver::Local<'d>,
    ) -> (
        Lease<State<'plane, 'd, F, T, Source, P>, lease::Open>,
        context::Context<'call, 'd>,
        app::Permit<'turn, 'd>,
    )
    where
        'turn: 'call,
    {
        let Self {
            mut state,
            work,
            permit,
        } = self;
        let (parent, waker) = {
            let task = state.parts_mut().0.occupied.as_mut_ptr();
            // SAFETY: binding is disjoint from the selected pinned field.
            let binding = unsafe { &mut *ptr::addr_of_mut!((*task).binding) };
            let (parent, waker) = binding.poll();
            (
                wake::RootWaker::from(parent),
                wake::Waker::from_parent(waker),
            )
        };
        let context = context::Context::from_waker(waker, parent, work, &mut *driver);
        (state, context, permit)
    }
}

impl<'plane, 'd, F, T: Copy, Q: Placement<'plane, 'd>, P: Variant<F>>
    Record<'plane, 'd, F, T, Q, P>
{
    /// # Safety
    /// The initialized allocation and place retain the same admitted task.
    pub(in crate::executor::task::storage) unsafe fn new(
        occupied: external::raw::Anchored<'plane, Node<'d, F, T>, Epoch>,
        place: Q,
    ) -> Self {
        Self {
            occupied,
            place,
            projection: PhantomData,
        }
    }

    pub fn idle(self) -> Entry<'plane, 'd, F, T, Q::Source, P> {
        // SAFETY: parking changes only custody of this fully initialized task.
        unsafe { Record::new(self.occupied, self.place.park()) }
    }

    pub fn owners(&self) -> pin::Pin<&'plane queue::Owned<'d, Q::Source>> {
        self.place.queue()
    }

    pub fn value(&mut self) -> pin::Pin<&mut P::Value> {
        // SAFETY: this owner keeps the selected field pinned until its destruction.
        unsafe { pin::Pin::new_unchecked(&mut *Node::field::<P>(self.occupied.as_mut_ptr())) }
    }

    pub fn target(&mut self) -> &mut T {
        let task = self.occupied.as_mut_ptr();
        // SAFETY: target is initialized and disjoint from the selected field.
        unsafe { &mut *ptr::addr_of_mut!((*task).target) }
    }

    /// # Safety
    /// Q is the current initialized variant; its value owns every F destructor.
    pub unsafe fn project<Next: Variant<F>>(self) -> Record<'plane, 'd, F, T, Q, Next> {
        let Self {
            occupied, place, ..
        } = self;
        Record {
            occupied,
            place,
            projection: PhantomData,
        }
    }

    /// # Safety
    /// Keep the original storage inaccessible until the returned vacancy is
    /// restored or retired. No selected field loan may survive this transition.
    pub unsafe fn take(mut self) -> (P::Value, Vacant<'plane, 'd, F, T, Q>)
    where
        P::Value: Unpin,
    {
        // SAFETY: this original task retains the complete initialized variant.
        let pointer = unsafe { Node::field::<P>(self.occupied.as_mut_ptr()) };
        let Self {
            occupied, place, ..
        } = self;
        let vacant = Vacant {
            occupied: ManuallyDrop::new(occupied),
            place: ManuallyDrop::new(place),
        };
        // SAFETY: this exact selected product is initialized, unpinned, and moved once.
        (unsafe { pointer.read() }, vacant)
    }

    /// # Safety
    /// Keep the original storage inaccessible until this vacant task is restored or
    /// retired. No selected field loan may survive this consuming transition.
    pub unsafe fn clear(mut self) -> Vacant<'plane, 'd, F, T, Q> {
        // SAFETY: this original task retains the complete initialized variant.
        let value = unsafe { Node::field::<P>(self.occupied.as_mut_ptr()) };
        let Self {
            occupied, place, ..
        } = self;
        let vacant = Vacant {
            occupied: ManuallyDrop::new(occupied),
            place: ManuallyDrop::new(place),
        };
        // SAFETY: the selected value owns every F destructor at its pinned address.
        unsafe { value.drop_in_place() };
        vacant
    }

    pub fn discard(mut self) -> T {
        let task = self.occupied.as_mut_ptr();
        // SAFETY: this occupied task retains P's complete initialized variant.
        let value = unsafe { Node::field::<P>(task) };
        // SAFETY: target is an initialized Copy field of this original task.
        let target = unsafe { ptr::addr_of!((*task).target).read() };
        self.place.detach();
        // SAFETY: the caller's payload proof belongs to this same detached task.
        unsafe {
            value.drop_in_place();
            ptr::addr_of_mut!((*task).binding).drop_in_place();
            self.occupied.release();
        }
        target
    }
}

impl<'a, 'd, F, T: Copy, Source: 'a, P: Variant<F>> State<'a, 'd, F, T, Source, P> {
    pub fn enqueue(self) -> Entry<'a, 'd, F, T, Source, P> {
        let at = Attached {
            queue: self.place.queue(),
            index: self.place.index(),
        };
        self.place.enqueue();
        // SAFETY: queue publication did not change this initialized task.
        unsafe { Record::new(self.occupied, at) }
    }
}

impl<'plane, 'd, F, T: Copy, Q: Placement<'plane, 'd>> Vacant<'plane, 'd, F, T, Q> {
    pub fn idle(self) -> Vacant<'plane, 'd, F, T, Attached<'plane, 'd, Q::Source>> {
        let mut this = ManuallyDrop::new(self);
        let (occupied, place) = unsafe {
            (
                ManuallyDrop::take(&mut this.occupied),
                ManuallyDrop::take(&mut this.place),
            )
        };
        Vacant {
            occupied: ManuallyDrop::new(occupied),
            place: ManuallyDrop::new(place.park()),
        }
    }

    /// Borrows this original uninitialized backing as one declared final variant.
    /// Its field owner must end before restoration or physical retirement.
    pub fn borrow<P: Variant<F>>(&mut self) -> slot::raw::Vacant<'_, P::Value> {
        // SAFETY: this vacancy retains the complete original F allocation.
        let pointer =
            unsafe { Node::field::<P>(self.occupied.as_mut_ptr()) }.cast::<MaybeUninit<P::Value>>();
        // SAFETY: this owner retains the full F extent after the old variant ended.
        // The returned exclusive field loan is bounded by this exact owner borrow.
        slot::raw::Vacant::new(unsafe { &mut *pointer })
    }

    pub fn write<P: Variant<F>>(mut self, value: P::Value) -> Record<'plane, 'd, F, T, Q, P> {
        // SAFETY: every previous selected field was consumed before this vacancy.
        unsafe { Node::field::<P>(self.occupied.as_mut_ptr()).write(value) };
        // SAFETY: the complete new variant is installed, with no remaining field loan.
        unsafe { self.assume_init::<P>() }
    }

    /// # Safety
    /// P's complete value is initialized at this original F base. No field loan or
    /// other value owner survives; no part of the old variant remains to destroy.
    pub unsafe fn assume_init<P: Variant<F>>(self) -> Record<'plane, 'd, F, T, Q, P> {
        let mut this = ManuallyDrop::new(self);
        // SAFETY: both original owners move once and this vacancy can no longer drop.
        unsafe {
            Record {
                occupied: ManuallyDrop::take(&mut this.occupied),
                place: ManuallyDrop::take(&mut this.place),
                projection: PhantomData,
            }
        }
    }
}

impl<'a, 'd, F, T: Copy, Q: Placement<'a, 'd>> Drop for Vacant<'a, 'd, F, T, Q> {
    fn drop(&mut self) {
        // SAFETY: F has ended; the original binding and target remain initialized.
        // Detach precedes binding destruction and physical reuse, including self-wake.
        unsafe {
            ManuallyDrop::take(&mut self.place).detach();
            let mut occupied = ManuallyDrop::take(&mut self.occupied);
            let task = occupied.as_mut_ptr();
            ptr::addr_of_mut!((*task).binding).drop_in_place();
            occupied.release();
        }
    }
}

impl<'a, 'd, F, T: Copy, Source: 'a, P: Variant<F>> Return for State<'a, 'd, F, T, Source, P> {
    type Item = ();

    fn return_item(mut self, (): ()) {
        let task = self.occupied.as_mut_ptr();
        // SAFETY: the selected value and original binding remain initialized.
        let parent = wake::RootWaker::from(unsafe { &*ptr::addr_of!((*task).binding) }.parent());
        self.place.enqueue();
        parent.wake();
    }
}
impl<'a, 'd, F, T: Copy, Source: 'a, P: Variant<F>> Entry<'a, 'd, F, T, Source, P> {
    pub fn try_wake(self, scope: owner::Scope<Source>) -> queue::Wake {
        let Some((index, wake)) = self.place.queue.front(scope) else {
            return queue::Wake::Idle;
        };
        // SAFETY: this original queue front retains a fully initialized task
        // in the same storage; no mutable value borrow remains.
        let entry = external::raw::Anchored::project(unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((&self.occupied, index.0))
        });
        wake::RootWaker::from(entry.binding.parent()).wake();
        wake
    }

    pub fn wake(mut self) {
        let entry = self.occupied.value();
        wake::Waker::from_parent(entry.project().binding.poll().1).wake();
    }
}
