use std::{cmp, mem};

use o3::depot::heap::raw;

use crate::driver::schedule::clock::timer::heap::{core::Core, tokens::Slot};

#[derive(Clone, Copy)]
pub(super) struct Root(());

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Position(usize);

impl<P: Ord, R> Core<P, R> {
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

    pub(super) fn min_priority(&self, root: Root) -> &P {
        self.priority_at(root.position())
    }

    pub(super) fn peek(&self) -> Option<&P> {
        let root = self.root()?;
        Some(self.min_priority(root))
    }

    fn slot(&self, pos: Position) -> Slot {
        // SAFETY: the same initialized heap position proves both slot and
        // priority planes, whose equal extent is fixed by Capacity.
        Slot::from_stored(unsafe { self.storage.as_ref().get_unchecked(pos.get()).assume_init() })
    }

    fn cmp(&self, priority: &P, slot: Slot, position: Position) -> cmp::Ordering {
        priority
            .cmp(self.priority_at(position))
            .then_with(|| slot.raw().cmp(&self.slot(position).raw()))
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

impl<P: Ord, R> Core<P, R> {
    pub(super) fn set_at(&mut self, position: Position, slot: Slot, prio: P) {
        // SAFETY: the armed resident proves this initialized position and unchanged slot identity.
        let _ = unsafe { raw::Source::replace::<true>(self, position.get(), (slot, prio)) };
    }

    pub(super) fn remove_at(&mut self, position: Position) -> (Slot, P) {
        // SAFETY: the armed resident or minimum proves this initialized position.
        unsafe { raw::Source::remove(self, position.get()) }
    }
}

pub(super) fn insert<P: Ord, R>(core: &mut Core<P, R>, slot: Slot, prio: P) {
    // SAFETY: the idle/fired leased slot is absent and reserves one spare heap position.
    unsafe { raw::Source::append(core, (slot, prio)) };
}

// SAFETY: this owner keeps all four planes and the initialized heap prefix
// together. The heap kernel uses only positions in that same exclusive loan.
unsafe impl<P: Ord, R> raw::Source for Core<P, R> {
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
        read(self, position)
    }

    unsafe fn shift(&mut self, source: usize, target: usize) {
        let value = read(self, source);
        write::<true, _, _>(self, target, value);
    }

    unsafe fn write<const PLACE: bool>(&mut self, position: usize, value: Self::Value) {
        write::<PLACE, _, _>(self, position, value);
    }
}

fn read<P: Ord, R>(core: &mut Core<P, R>, position: usize) -> (Slot, P) {
    let slot = core.slot(Position(position));
    // SAFETY: the heap kernel owns this initialized position and keeps the
    // exclusive core loan until this moved value is stored.
    let priority = unsafe {
        core.storage
            .tail()
            .get_unchecked(position)
            .assume_init_read()
    };
    (slot, priority)
}

fn write<const PLACE: bool, P: Ord, R>(
    core: &mut Core<P, R>,
    position: usize,
    (slot, priority): (Slot, P),
) {
    if PLACE {
        // SAFETY: the heap kernel retains an in-capacity hole in this exact core;
        // the moved slot is initialized here before its reverse map is updated.
        unsafe {
            *core.storage.as_mut().get_unchecked_mut(position) = mem::MaybeUninit::new(slot.raw())
        };
    }
    // SAFETY: the engine owns this vacant priority position and its replacement.
    // Capacity gives the priority plane the same extent as the slot plane.
    unsafe {
        *core.storage.parts_mut().2.get_unchecked_mut(position) = mem::MaybeUninit::new(priority)
    };
    if PLACE {
        core.write_state(slot, position as u32);
    }
}

const _: () = {
    assert!(mem::size_of::<Root>() == 0);
    assert!(mem::size_of::<Position>() == mem::size_of::<usize>());
};
