use std::{cmp, mem, ptr};

use o3::{alloc, depot::heap};

use crate::driver::schedule::clock::timer::heap::{
    FIRED, FREE, IDLE, State, capacity::Capacity, tokens::Slot,
};

type Storage<P, R> =
    alloc::raw::Block<Capacity<P, R>, Counts, (ptr::NonNull<u32>, ptr::NonNull<Resident<R>>)>;

pub(super) union Resident<R> {
    pub(super) next: u32,
    pub(super) value: mem::ManuallyDrop<R>,
}

pub(in crate::driver::schedule::clock::timer::heap) struct Core<P: Ord, R> {
    pub(super) storage: Storage<P, R>,
}

pub(super) struct Counts {
    pub(super) len: u32,
    free: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Free(());

#[derive(Clone, Copy)]
pub(super) struct Root(());

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Position(usize);

impl<P: Ord, R> Core<P, R> {
    pub(in crate::driver::schedule::clock::timer::heap) fn try_new(
        cap: usize,
    ) -> Result<Self, alloc::Error> {
        let extent = Capacity::new(cap)?;
        let count = extent.count();
        let counts = Counts {
            len: 0,
            free: if count.get() == 0 { FREE } else { 0 },
        };
        Ok(Self {
            storage: alloc::raw::Uninit::try_parts(extent, counts, |index| {
                let next = if index + 1 == count.get() {
                    FREE
                } else {
                    (index + 1) as u32
                };
                (FREE, Resident { next })
            })?,
        })
    }

    pub(super) fn free(&self) -> Option<Free> {
        (self.storage.state.free != FREE).then_some(Free(()))
    }

    pub(super) fn lease(&mut self, item: R, free: Free) -> Slot {
        let () = free.0;
        let raw = self.storage.state.free;
        // SAFETY: Vacancy retains the exclusive heap loan from free(), so this
        // unchanged free-list head is in capacity and contains its next link.
        let entry = unsafe { self.storage.extra_mut().1.get_unchecked_mut(raw as usize) };
        // SAFETY: the free-list head has not yet been changed to a live value.
        let next = unsafe { entry.next };
        entry.value = mem::ManuallyDrop::new(item);
        self.storage.state.free = next;
        let slot = Slot::from_stored(raw);
        self.write_state(slot, IDLE);
        slot
    }

    pub(super) fn release(&mut self, slot: Slot) -> (R, Option<P>) {
        let priority = match self.phase(slot) {
            State::Armed(position) => Some(self.remove_at(position).1),
            State::Idle | State::Fired => None,
        };
        let free = self.storage.state.free;
        // SAFETY: the consumed branded lease names this live in-capacity slot.
        let entry = unsafe { self.storage.extra_mut().1.get_unchecked_mut(slot.offset()) };
        // SAFETY: the live slot contains one initialized value, moved once here.
        let item = unsafe { mem::ManuallyDrop::take(&mut entry.value) };
        entry.next = free;
        self.storage.state.free = slot.raw();
        self.write_state(slot, FREE);
        (item, priority)
    }

    pub(super) fn resident(&self, slot: Slot) -> &R {
        // SAFETY: the branded lease proves this in-capacity slot contains a value;
        // the shared heap loan prevents release for the returned borrow.
        unsafe { &self.storage.extra().1.get_unchecked(slot.offset()).value }
    }

    pub(super) fn set(&mut self, slot: Slot, prio: P) {
        match self.phase(slot) {
            State::Armed(position) => {
                // SAFETY: the armed resident proves this initialized position and unchanged slot identity.
                let _ = unsafe {
                    <Self as heap::raw::Source>::replace::<true>(self, position.get(), (slot, prio))
                };
            }
            State::Idle | State::Fired => self.insert(slot, prio),
        }
    }

    pub(super) fn clear(&mut self, slot: Slot) {
        let priority = match self.phase(slot) {
            State::Armed(position) => Some(self.remove_at(position).1),
            State::Idle | State::Fired => None,
        };
        self.write_state(slot, IDLE);
        drop(priority);
    }

    pub(super) fn fire(&mut self, root: Root) -> Slot {
        let (slot, priority) = self.remove_at(root.position());
        self.write_state(slot, FIRED);
        drop(priority);
        slot
    }

    pub(super) fn write_state(&mut self, slot: Slot, state: u32) {
        // SAFETY: slots originate from this heap's retained lease, free-list head
        // or minimum, all bounded by its unchanged allocation extent.
        unsafe { *self.storage.extra_mut().0.get_unchecked_mut(slot.offset()) = state };
    }

    pub(super) fn phase(&self, slot: Slot) -> State<Position> {
        // SAFETY: the branded live slot is within this heap's initialized plane.
        match unsafe { *self.storage.extra().0.get_unchecked(slot.offset()) } {
            IDLE => State::Idle,
            FIRED => State::Fired,
            state => State::Armed(Position::from_state(state)),
        }
    }

    pub(super) fn priority_at(&self, pos: Position) -> &P {
        // SAFETY: this position comes from an armed resident's reverse map, a
        // retained nonempty root, or an initialized o3 heap entry. Each names
        // this core's initialized prefix; the shared core loan retains P.
        unsafe {
            self.storage
                .tail()
                .get_unchecked(pos.get())
                .assume_init_ref()
        }
    }

    pub(super) fn root(&self) -> Option<Root> {
        (self.storage.state.len != 0).then_some(Root(()))
    }

    fn slot(&self, pos: Position) -> Slot {
        // SAFETY: the same initialized heap position proves both slot and
        // priority planes, whose equal extent is fixed by Capacity.
        Slot::from_stored(unsafe { self.storage.as_ref().get_unchecked(pos.get()).assume_init() })
    }

    fn cmp(&self, priority: &P, slot: Slot, position: Position) -> cmp::Ordering {
        match priority.cmp(self.priority_at(position)) {
            cmp::Ordering::Equal => slot.raw().cmp(&self.slot(position).raw()),
            order => order,
        }
    }

    pub(super) fn remove_at(&mut self, position: Position) -> (Slot, P) {
        // SAFETY: the armed resident or minimum proves this initialized position.
        unsafe { <Self as heap::raw::Source>::remove(self, position.get()) }
    }

    pub(super) fn insert(&mut self, slot: Slot, prio: P) {
        // SAFETY: the idle/fired leased slot is absent and reserves one spare heap position.
        unsafe { <Self as heap::raw::Source>::append(self, (slot, prio)) };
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

impl Root {
    pub(super) const fn position(self) -> Position {
        Position(0)
    }
}

impl Position {
    pub(super) const fn from_state(state: u32) -> Self {
        Self(state as usize)
    }

    const fn get(self) -> usize {
        self.0
    }
}

// SAFETY: this owner keeps all four planes and the initialized heap prefix
// together. The heap kernel uses only positions in that same exclusive loan.
unsafe impl<P: Ord, R> heap::raw::Source for Core<P, R> {
    type Value = (Slot, P);

    fn len(&self) -> u32 {
        self.storage.state.len
    }

    unsafe fn len_mut(&mut self) -> &mut u32 {
        &mut self.storage.state.len
    }

    unsafe fn compare(&self, position: usize, (slot, priority): &Self::Value) -> cmp::Ordering {
        self.cmp(priority, *slot, Position(position))
    }

    unsafe fn direction(&self, position: usize, (_, priority): &Self::Value) -> cmp::Ordering {
        priority.cmp(self.priority_at(Position(position)))
    }

    unsafe fn compare_at(&self, left: usize, right: usize) -> cmp::Ordering {
        let left = Position(left);
        self.cmp(self.priority_at(left), self.slot(left), Position(right))
    }

    unsafe fn read<const REMOVE: bool>(&mut self, position: usize) -> Self::Value {
        let slot = self.slot(Position(position));
        // SAFETY: the heap kernel owns this initialized position and keeps the
        // exclusive core loan until this moved value is stored.
        let priority = unsafe {
            self.storage
                .tail()
                .get_unchecked(position)
                .assume_init_read()
        };
        (slot, priority)
    }

    unsafe fn shift(&mut self, source: usize, target: usize) {
        // SAFETY: the heap kernel retains this initialized source and vacant destination.
        let value = unsafe { self.read::<false>(source) };
        // SAFETY: the exclusive loan and unchanged extent retain the destination hole.
        unsafe { self.write::<true>(target, value) };
    }

    unsafe fn write<const PLACE: bool>(&mut self, position: usize, (slot, priority): Self::Value) {
        if PLACE {
            // SAFETY: the heap kernel retains an in-capacity hole in this exact core;
            // the moved slot is initialized here before its reverse map is updated.
            unsafe {
                *self.storage.as_mut().get_unchecked_mut(position) =
                    mem::MaybeUninit::new(slot.raw())
            };
        }
        // SAFETY: the engine owns this vacant priority position and its replacement.
        // Capacity gives the priority plane the same extent as the slot plane.
        unsafe {
            *self.storage.parts_mut().2.get_unchecked_mut(position) =
                mem::MaybeUninit::new(priority)
        };
        if PLACE {
            self.write_state(slot, position as u32);
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Free>() == 0);
    assert!(mem::size_of::<Root>() == 0);
    assert!(mem::size_of::<Position>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Counts>() == 2 * mem::size_of::<u32>());
    assert!(mem::size_of::<Core<u64, u8>>() == 6 * mem::size_of::<usize>());
};
