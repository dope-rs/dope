use std::{cell, cmp, marker, mem, num::NonZero, ops, ptr};

use o3::{
    alloc::{self, plane},
    base::marker::ThreadBound,
    depot::{capacity, heap},
};

use crate::driver::schedule::clock::timer::{
    self,
    heap::{FIRED, FREE, IDLE, Min, Slot, State},
};

pub(in crate::driver::schedule::clock::timer) fn command<'d, T>(
    timer: timer::Timer<'d>,
    op: impl for<'turn> FnOnce(timer::Command<'turn, 'd>) -> T,
) -> T {
    // SAFETY: this generation supplies every timer lease; each timer operation
    // runs one non-reentrant command, and its exclusive loan cannot escape.
    unsafe { timer.driver.shared.context().timer().loan(op) }
}

/// Persistent branded heap with non-Copy residents and their Drop obligations.
/// Preserves the four-plane layout, six-word owner, and 128-byte resident alignment.
/// Loans are allocation-free and exclusively borrow this store's retained state.
#[repr(transparent)]
pub struct Store<P: Ord, R, Tag = ()> {
    inner: cell::UnsafeCell<Core<P, R>>,
    tag: marker::PhantomData<cell::Cell<Tag>>,
}

impl<P: Ord, R, Tag> Store<P, R, Tag> {
    /// Allocates the fixed-capacity store inside its persistent owner cell.
    pub fn try_new(cap: usize) -> Result<Self, alloc::Error> {
        use alloc::raw::Rows;

        if cap > (u32::MAX - 2) as usize || cap > Capacity::<P, R>::EXTRA_MAX {
            return Err(alloc::Overflow.into());
        }
        let extent = Capacity {
            count: capacity::Count::new(cap as u32),
            ownership: marker::PhantomData,
        };
        let counts = Counts {
            len: 0,
            free: if cap == 0 { FREE } else { 0 },
        };
        let mut fill = alloc::raw::Uninit::try_new(extent)?.fill::<(plane::Extra, plane::Last)>();
        let storage = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(mut vacant) => {
                    let next = if vacant.index() + 1 == cap {
                        FREE
                    } else {
                        (vacant.index() + 1) as u32
                    };
                    let (state, resident) = vacant.as_mut_ptr();
                    unsafe {
                        state.write(FREE);
                        (&raw mut (*resident.as_ptr()).next).write(next as usize);
                        vacant.assume()
                    }
                }
                ops::ControlFlow::Break(memory) => break memory.finish(counts),
            };
        };
        Ok(Self {
            inner: cell::UnsafeCell::new(Core {
                storage,
                thread: marker::PhantomData,
            }),
            tag: marker::PhantomData,
        })
    }

    /// Runs `op` with one non-escaping exclusive loan.
    ///
    /// # Safety
    /// Every lease used by `op` must originate from `self`, and no other loan may overlap `op`.
    pub unsafe fn loan<'id, T>(
        &'id self,
        op: impl for<'a> FnOnce(Min<'a, 'id, P, R, Tag>) -> T,
    ) -> T {
        // SAFETY: the caller excludes overlapping loans. The higher-ranked
        // callback cannot return this exclusive core borrow.
        op(Min::new(unsafe { &mut *self.inner.get() }))
    }
}

#[repr(transparent)]
struct Capacity<P, R> {
    count: capacity::Count,
    ownership: marker::PhantomData<(P, R)>,
}

// SAFETY: construction proves the slot domain and all four immutable planes.
unsafe impl<P, R> alloc::raw::Shape for Capacity<P, R> {
    type Root = Slot;
    type Tail = mem::MaybeUninit<P>;
    type Extra = u32;
    type Last = Resident<R>;

    fn len(&self) -> usize {
        self.count.get()
    }
}

// SAFETY: Shape retains one count for all four planes and uses its default
// tail_len; construction admits that count against the complete EXTRA_MAX.
unsafe impl<P, R> alloc::raw::Rows for Capacity<P, R> {}

type Storage<P, R> =
    alloc::raw::Block<Capacity<P, R>, Counts, (ptr::NonNull<u32>, ptr::NonNull<Resident<R>>)>;

union Resident<R> {
    next: usize,
    value: mem::ManuallyDrop<R>,
}

pub(super) struct Core<P: Ord, R> {
    storage: Storage<P, R>,
    thread: marker::PhantomData<ThreadBound>,
}

struct Counts {
    len: u32,
    free: u32,
}

pub(super) struct Vacant<'a, P: Ord, R>(&'a mut Core<P, R>);

pub(super) struct Root<'a, P: Ord, R>(&'a mut Core<P, R>);

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Position(usize);

impl<P: Ord, R> Core<P, R> {
    pub(super) fn free(&mut self) -> Option<Vacant<'_, P, R>> {
        (self.storage.state.free != FREE).then_some(Vacant(self))
    }

    pub(super) fn release(&mut self, slot: Slot) -> (R, Option<P>) {
        let priority = self.take_armed(slot);
        let free = self.storage.state.free;
        // SAFETY: the consumed branded lease names this live in-capacity slot.
        let entry = unsafe {
            self.storage
                .extra_mut()
                .1
                .get_unchecked_mut(slot.into_usize())
        };
        // SAFETY: the live slot contains one initialized value, moved once here.
        let item = unsafe { mem::ManuallyDrop::take(&mut entry.value) };
        entry.next = free as usize;
        self.storage.state.free = slot.get();
        self.write_state(slot, FREE);
        (item, priority)
    }

    pub(super) fn resident(&self, slot: Slot) -> &R {
        // SAFETY: the branded lease proves this in-capacity slot contains a value;
        // the shared heap loan prevents release for the returned borrow.
        unsafe {
            &self
                .storage
                .extra()
                .1
                .get_unchecked(slot.into_usize())
                .value
        }
    }

    pub(super) fn set<const REPLACE: bool>(&mut self, slot: Slot, prio: P) {
        match self.phase(slot) {
            State::Armed(position) if REPLACE => {
                let planes = self.planes(self.storage.state.len);
                let spot = position.0 as u32;
                // SAFETY: the armed resident proves this initialized position and unchanged slot identity.
                let old = unsafe {
                    let old = planes.ranks.add(position.0).read();
                    let rank = heap::raw::Tied(&prio, &slot);
                    match prio.cmp(&old) {
                        cmp::Ordering::Less => {
                            let at = heap::raw::Source::rise(&planes, spot, rank);
                            planes.place(at, slot, prio);
                        }
                        cmp::Ordering::Equal => planes.ranks.add(position.0).write(prio),
                        cmp::Ordering::Greater => {
                            let at = heap::raw::Source::sink(&planes, spot, rank);
                            planes.place(at, slot, prio);
                        }
                    }
                    old
                };
                drop(old);
            }
            State::Idle | State::Fired => self.insert(slot, prio),
            State::Armed(_) => {}
        }
    }

    pub(super) fn clear(&mut self, slot: Slot) {
        let priority = self.take_armed(slot);
        self.write_state(slot, IDLE);
        drop(priority);
    }

    fn take_armed(&mut self, slot: Slot) -> Option<P> {
        match self.phase(slot) {
            State::Armed(position) => Some(self.remove_at(position).1),
            State::Idle | State::Fired => None,
        }
    }

    pub(super) fn write_state(&mut self, slot: Slot, state: u32) {
        // SAFETY: slots originate from this heap's retained lease, free-list head
        // or minimum, all bounded by its unchanged allocation extent.
        unsafe {
            *self
                .storage
                .extra_mut()
                .0
                .get_unchecked_mut(slot.into_usize()) = state
        };
    }

    pub(super) fn phase(&self, slot: Slot) -> State<Position> {
        // SAFETY: the branded live slot is within this heap's initialized plane.
        match unsafe { *self.storage.extra().0.get_unchecked(slot.into_usize()) } {
            IDLE => State::Idle,
            FIRED => State::Fired,
            state => State::Armed(Position(state as usize)),
        }
    }

    pub(super) fn priority_at(&self, pos: Position) -> &P {
        // SAFETY: this position comes from an armed resident's reverse map, a
        // retained nonempty root, or an initialized o3 heap entry. Each names
        // this core's initialized prefix; the shared core loan retains P.
        unsafe { self.storage.tail().get_unchecked(pos.0).assume_init_ref() }
    }

    pub(super) fn root(&mut self) -> Option<Root<'_, P, R>> {
        (self.storage.state.len != 0).then_some(Root(self))
    }

    pub(super) fn peek(&self) -> Option<&P> {
        (self.storage.state.len != 0).then(|| self.priority_at(Position(0)))
    }

    fn planes(&mut self, len: u32) -> Planes<'_, P> {
        let states = ptr::NonNull::from(self.storage.extra_mut().0).cast();
        let (_, slots, ranks) = self.storage.parts_mut();
        Planes {
            slots: ptr::NonNull::from(slots).cast(),
            ranks: ptr::NonNull::from(ranks).cast(),
            states,
            len,
            loan: marker::PhantomData,
        }
    }

    pub(super) fn remove_at(&mut self, position: Position) -> (Slot, P) {
        let end = self.storage.state.len - 1;
        self.storage.state.len = end;
        let planes = self.planes(end);
        let spot = position.0 as u32;
        // SAFETY: the armed resident or minimum proves this initialized position.
        unsafe {
            let gone = planes.take(spot);
            if spot != end {
                let (slot, rank) = planes.take(end);
                let last = heap::raw::Tied(&rank, &slot);
                let at = heap::raw::Source::settle(&planes, spot, last);
                planes.place(at, slot, rank);
            }
            gone
        }
    }

    pub(super) fn insert(&mut self, slot: Slot, prio: P) {
        let spot = self.storage.state.len;
        self.storage.state.len = spot + 1;
        let planes = self.planes(spot);
        // SAFETY: the idle/fired leased slot is absent and reserves one spare heap position.
        unsafe {
            let rank = heap::raw::Tied(&prio, &slot);
            let at = heap::raw::Source::rise(&planes, spot, rank);
            planes.place(at, slot, prio);
        }
    }
}

struct Planes<'a, P> {
    slots: ptr::NonNull<Slot>,
    ranks: ptr::NonNull<P>,
    states: ptr::NonNull<u32>,
    len: u32,
    loan: marker::PhantomData<&'a mut P>,
}

impl<P> Planes<'_, P> {
    unsafe fn take(&self, spot: u32) -> (Slot, P) {
        unsafe {
            (
                self.slots.add(spot as usize).read(),
                self.ranks.add(spot as usize).read(),
            )
        }
    }

    unsafe fn place(&self, spot: u32, slot: Slot, rank: P) {
        unsafe {
            self.slots.add(spot as usize).write(slot);
            self.ranks.add(spot as usize).write(rank);
            self.states.add(slot.into_usize()).write(spot);
        }
    }
}

impl<P: Ord> heap::raw::Source for Planes<'_, P> {
    type Rank<'a>
        = heap::raw::Tied<'a, P, &'a Slot>
    where
        Self: 'a;

    fn len(&self) -> u32 {
        self.len
    }

    unsafe fn rank(&self, spot: u32) -> Self::Rank<'_> {
        unsafe {
            heap::raw::Tied(
                self.ranks.add(spot as usize).as_ref(),
                self.slots.add(spot as usize).as_ref(),
            )
        }
    }

    unsafe fn shift(&self, from: u32, to: u32) {
        unsafe {
            let (slot, rank) = self.take(from);
            self.place(to, slot, rank);
        }
    }
}

impl<P: Ord, R> Drop for Core<P, R> {
    fn drop(&mut self) {
        if mem::needs_drop::<P>() {
            let (counts, _, values) = self.storage.parts_mut();
            for position in (0..counts.len as usize).rev() {
                // SAFETY: terminal ownership retains the initialized priority
                // prefix; reverse traversal preserves the prior removal order.
                unsafe { values.get_unchecked_mut(position).assume_init_drop() };
            }
        }
        if mem::needs_drop::<R>() {
            let (states, values) = self.storage.extra_mut();
            for (state, resident) in states.iter().zip(values) {
                if *state != FREE {
                    // SAFETY: the equal planes pair each non-free slot with its
                    // initialized resident, owned only by this terminal traversal.
                    unsafe { mem::ManuallyDrop::drop(&mut resident.value) };
                }
            }
        }
    }
}

impl<P: Ord, R> Vacant<'_, P, R> {
    pub(super) fn lease(self, item: R) -> NonZero<u32> {
        let core = self.0;
        let raw = core.storage.state.free;
        // SAFETY: Vacancy retains the exclusive heap loan from free(), so this
        // unchanged free-list head is in capacity and contains its next link.
        let entry = unsafe { core.storage.extra_mut().1.get_unchecked_mut(raw as usize) };
        // SAFETY: the free-list head has not yet been changed to a live value.
        let next = unsafe { entry.next } as u32;
        entry.value = mem::ManuallyDrop::new(item);
        core.storage.state.free = next;
        let position = NonZero::<u32>::MIN.saturating_add(raw);
        core.write_state(Slot::from_one(position), IDLE);
        position
    }
}

impl<'a, P: Ord, R> Root<'a, P, R> {
    pub(super) fn priority(&self) -> &P {
        self.0.priority_at(Position(0))
    }

    pub(super) fn fire(self) -> &'a R {
        let core = self.0;
        let (slot, priority) = core.remove_at(Position(0));
        core.write_state(slot, FIRED);
        drop(priority);
        core.resident(slot)
    }
}

const _: () = {
    assert!(mem::size_of::<Position>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Counts>() == 2 * mem::size_of::<u32>());
    assert!(mem::size_of::<Slot>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Store<u128, u64>>() == 6 * mem::size_of::<usize>());
    assert!(mem::align_of::<Store<u128, u64>>() == mem::align_of::<usize>());
};
