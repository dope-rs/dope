use std::{
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit, align_of, size_of},
    pin, ptr,
};

use o3::{
    base::{cell::region, num::Epoch},
    depot::{self, arena::slab::external, index::Initialized, queue::links},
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
    executor::task::storage::fixed::Id,
    executor::task::storage::fixed::schedule::{queue, ready::owned},
};

#[pin_project::pin_project]
pub(in crate::executor::task::storage) struct Node<'d, F, T: Copy> {
    #[pin]
    fiber: F,
    pub(super) binding: task::raw::Root<'d>,
    target: T,
}

impl<'d, F, T: Copy> Node<'d, F, T> {
    // SAFETY: node addresses this exclusive original allocation, initialized or vacant.
    unsafe fn field<P: Variant<F>>(node: *mut Self) -> *mut P::Value {
        const {
            assert!(size_of::<P::Value>() <= size_of::<F>());
            assert!(align_of::<F>() >= align_of::<P::Value>());
        }
        // SAFETY: the allocation retains the complete original F extent.
        unsafe { ptr::addr_of_mut!((*node).fiber).cast() }
    }

    // SAFETY: the task has been detached and its selected fiber has ended.
    unsafe fn drop_binding(node: *mut Self) {
        unsafe { ptr::addr_of_mut!((*node).binding).drop_in_place() };
    }
}

/// # Safety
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

impl<Tag, F, Id> Future<Tag, F, Id> {
    pub fn fiber(self: pin::Pin<&mut Self>) -> pin::Pin<&mut F> {
        self.project().future
    }
}

#[must_use = "an admission reserves one task until insertion or drop"]
pub struct Admission<'a, 's, 'd, F, D, T: Copy, Source> {
    pub(in crate::executor::task::storage) slot: external::raw::Anchor<'a, Node<'d, F, T>, Epoch>,
    pub(in crate::executor::task::storage) binding: task::raw::Root<'d>,
    pub(in crate::executor::task::storage) prepared: owned::Prepared<'a, 'd, Source>,
    pub(in crate::executor::task::storage) proof: region::Identity<'s>,
    pub(in crate::executor::task::storage) domain: PhantomData<fn(D) -> D>,
}

impl<'a, 's, 'd, F, D, T: Copy, Source: 'a> Admission<'a, 's, 'd, F, D, T, Source> {
    pub fn insert(self, value: (F, T)) -> Id<'s, 'd, D, external::Key<Epoch>> {
        let (id, state) = self.install::<()>(value.0, value.1);
        Return::return_item(state, ());
        id
    }

    pub fn install<P: Variant<F>>(
        mut self,
        value: P::Value,
        target: T,
    ) -> Installed<'a, 's, 'd, F, D, T, Source, P> {
        // SAFETY: this writes the complete selected value to this reservation.
        unsafe {
            Node::field::<P>(self.slot.uninit().as_mut_ptr()).write(value);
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
    ) -> Installed<'a, 's, 'd, F, D, T, Source, P>
    where
        P: Variant<F, Value = Future<P, V, I>>,
        M: FnOnce(A) -> V,
    {
        // SAFETY: this reservation retains the original uninitialized Node allocation.
        let value = unsafe { Node::field::<P>(self.slot.uninit().as_mut_ptr()) };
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
    unsafe fn finish<P: Variant<F>>(
        mut self,
        target: T,
    ) -> Installed<'a, 's, 'd, F, D, T, Source, P> {
        let entry = self.slot.uninit().as_mut_ptr();
        // SAFETY: binding and target complete this same unpublished Node.
        unsafe {
            ptr::addr_of_mut!((*entry).binding).write(self.binding);
            ptr::addr_of_mut!((*entry).target).write(target);
        }
        // SAFETY: all fields of the original task are initialized.
        let (key, occupied) = unsafe { self.slot.publish() };
        // SAFETY: this reservation supplied both the published physical slot and its owner lane.
        unsafe {
            let dequeued = owned::raw::Entry::attach(self.prepared, occupied.index());
            (Id::new(key, self.proof), Record::new(occupied, dequeued))
        }
    }
}

pub trait Placement<'a, 'd> {
    type Source: 'a;
    fn queue(&self) -> pin::Pin<&'a owned::Queue<'d, Self::Source>>;
    fn detach(self);
    fn park(self) -> Attached<'a, 'd, Self::Source>;
}

/// Existing entry metadata: a resident borrow does not dequeue runnable work.
pub struct Attached<'a, 'd, Source> {
    pub(in crate::executor::task::storage) queue: pin::Pin<&'a owned::Queue<'d, Source>>,
    pub(in crate::executor::task::storage) index: links::Index,
}
impl<'a, 'd, Source: 'a> Placement<'a, 'd> for Attached<'a, 'd, Source> {
    type Source = Source;
    fn queue(&self) -> pin::Pin<&'a owned::Queue<'d, Source>> {
        self.queue
    }
    fn detach(self) {
        owned::raw::Entry::detach(self);
    }
    fn park(self) -> Self {
        self
    }
}

/// The same initialized task allocation with its actual queue custody.
pub struct Record<'a, 'd, F, T: Copy, Q: Placement<'a, 'd>, P: Variant<F> = ()> {
    occupied: Occupied<'a, 'd, F, T>,
    place: Q,
    projection: PhantomData<fn() -> P>,
}
type Occupied<'a, 'd, F, T> = external::raw::Anchored<'a, Node<'d, F, T>, Epoch>;
type Installed<'a, 's, 'd, F, D, T, Source, P> = (
    Id<'s, 'd, D, external::Key<Epoch>>,
    State<'a, 'd, F, T, Source, P>,
);
type PollParts<'call, 'turn, 'd, S> = (
    Lease<S, lease::Open>,
    context::Context<'call, 'd>,
    app::Permit<'turn, 'd>,
);
type State<'a, 'd, F, T, Source, P = ()> = Record<'a, 'd, F, T, owned::Dequeued<'a, 'd, Source>, P>;
type Entry<'a, 'd, F, T, Source, P = ()> = Record<'a, 'd, F, T, Attached<'a, 'd, Source>, P>;

pub struct Vacant<'a, 'd, F, T: Copy, Q: Placement<'a, 'd>> {
    parts: ManuallyDrop<(Occupied<'a, 'd, F, T>, Q)>,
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
    ) -> PollParts<'call, 'turn, 'd, State<'plane, 'd, F, T, Source, P>>
    where
        'turn: 'call,
    {
        let Self {
            mut state,
            work,
            permit,
        } = self;
        let (parent, waker) = state.parts_mut().0.occupied.value().binding.poll();
        let context = context::Context::from_waker(
            wake::Waker::from_parent(waker),
            parent.into(),
            work,
            driver,
        );
        (state, context, permit)
    }
}

impl<'plane, 'd, F, T: Copy, Q: Placement<'plane, 'd>, P: Variant<F>>
    Record<'plane, 'd, F, T, Q, P>
{
    /// # Safety
    /// The initialized allocation and place retain the same admitted task.
    pub(in crate::executor::task::storage) unsafe fn new(
        occupied: Occupied<'plane, 'd, F, T>,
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

    pub fn owners(&self) -> pin::Pin<&'plane owned::Queue<'d, Q::Source>> {
        self.place.queue()
    }

    pub fn value(&mut self) -> pin::Pin<&mut P::Value> {
        // SAFETY: this owner keeps the selected field pinned until its destruction.
        unsafe { pin::Pin::new_unchecked(&mut *Node::field::<P>(self.occupied.as_mut_ptr())) }
    }

    pub fn target(&mut self) -> &mut T {
        self.occupied.value().project().target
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
        // SAFETY: this exact selected product is initialized, unpinned, and moved once.
        let value = unsafe { Node::field::<P>(self.occupied.as_mut_ptr()).read() };
        (value, unsafe { self.into_vacant() })
    }

    /// # Safety
    /// Keep the original storage inaccessible until this vacant task is restored or
    /// retired. No selected field loan may survive this consuming transition.
    pub unsafe fn clear(mut self) -> Vacant<'plane, 'd, F, T, Q> {
        // SAFETY: the selected value owns every F destructor at its pinned address.
        unsafe {
            Node::field::<P>(self.occupied.as_mut_ptr()).drop_in_place();
            self.into_vacant()
        }
    }

    // SAFETY: the fiber has been moved or destroyed, and the binding is still live.
    unsafe fn into_vacant(self) -> Vacant<'plane, 'd, F, T, Q> {
        Vacant {
            parts: ManuallyDrop::new((self.occupied, self.place)),
        }
    }

    pub fn discard(self) -> T {
        let mut slot = self.occupied.retire();
        let task = slot.as_mut_ptr();
        // SAFETY: this occupied task retains P's complete initialized variant.
        let value = unsafe { Node::field::<P>(task) };
        // SAFETY: target is an initialized Copy field of this original task.
        let target = unsafe { ptr::addr_of!((*task).target).read() };
        self.place.detach();
        // SAFETY: the caller's payload proof belongs to this same detached task.
        unsafe {
            value.drop_in_place();
            Node::drop_binding(task);
            slot.release();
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
        owned::raw::Entry::enqueue(self.place);
        // SAFETY: queue publication did not change this initialized task.
        unsafe { Record::new(self.occupied, at) }
    }
}

impl<'plane, 'd, F, T: Copy, Q: Placement<'plane, 'd>> Vacant<'plane, 'd, F, T, Q> {
    fn into_parts(self) -> (Occupied<'plane, 'd, F, T>, Q) {
        let mut this = ManuallyDrop::new(self);
        // SAFETY: consuming the vacancy transfers both owners and disarms its Drop.
        unsafe { ManuallyDrop::take(&mut this.parts) }
    }

    pub fn idle(self) -> Vacant<'plane, 'd, F, T, Attached<'plane, 'd, Q::Source>> {
        let (occupied, place) = self.into_parts();
        Vacant {
            parts: ManuallyDrop::new((occupied, place.park())),
        }
    }

    /// Borrows this original uninitialized backing as one declared final variant.
    /// Its field owner must end before restoration or physical retirement.
    pub fn borrow<P: Variant<F>>(&mut self) -> slot::raw::Vacant<'_, P::Value> {
        // SAFETY: this vacancy retains the complete original F allocation.
        let pointer =
            unsafe { Node::field::<P>(self.parts.0.as_mut_ptr()) }.cast::<MaybeUninit<P::Value>>();
        // SAFETY: this owner retains the full F extent after the old variant ended.
        // The returned exclusive field loan is bounded by this exact owner borrow.
        slot::raw::Vacant::new(unsafe { &mut *pointer })
    }

    /// # Safety
    /// P's complete value is initialized at this original F base. No field loan or
    /// other value owner survives; no part of the old variant remains to destroy.
    pub unsafe fn assume_init<P: Variant<F>>(self) -> Record<'plane, 'd, F, T, Q, P> {
        let (occupied, place) = self.into_parts();
        unsafe { Record::new(occupied, place) }
    }
}

impl<'a, 'd, F, T: Copy, Q: Placement<'a, 'd>> Drop for Vacant<'a, 'd, F, T, Q> {
    fn drop(&mut self) {
        // SAFETY: F has ended; the original binding and target remain initialized.
        // Detach precedes binding destruction and physical reuse, including self-wake.
        unsafe {
            let (occupied, place) = ManuallyDrop::take(&mut self.parts);
            place.detach();
            let mut slot = occupied.retire();
            Node::drop_binding(slot.as_mut_ptr());
            slot.release();
        }
    }
}

impl<'a, 'd, F, T: Copy, Source: 'a, P: Variant<F>> Return for State<'a, 'd, F, T, Source, P> {
    type Item = ();

    fn return_item(self, (): ()) {
        owned::raw::Entry::enqueue(self.place);
        self.occupied.into_value().binding.parent().wake();
    }
}
impl<'a, 'd, F, T: Copy, Source: 'a, P: Variant<F>> Entry<'a, 'd, F, T, Source, P> {
    // SAFETY: the queue and the occupied slot belong to the same fixed pool.
    pub(in crate::executor::task::storage) unsafe fn attach(
        occupied: Occupied<'a, 'd, F, T>,
        queue: pin::Pin<&'a owned::Queue<'d, Source>>,
    ) -> Self {
        let place = Attached {
            queue,
            index: occupied.index(),
        };
        unsafe { Record::new(occupied, place) }
    }

    pub fn try_wake(self, scope: owner::Scope<Source>) -> queue::Wake {
        let Some((index, wake)) = self.place.queue.front(scope) else {
            return queue::Wake::Idle;
        };
        // SAFETY: this original queue front retains a fully initialized task
        // in the same storage; no mutable value borrow remains.
        let entry = external::raw::Anchored::project(unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((&self.occupied, index))
        });
        entry.binding.parent().wake();
        wake
    }

    pub fn wake(mut self) {
        let entry = self.occupied.value();
        wake::Waker::from_parent(entry.project().binding.poll().1).wake();
    }
}
