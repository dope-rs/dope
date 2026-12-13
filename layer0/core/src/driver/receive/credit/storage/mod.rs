//! Reusable exact slots whose linear leases may outlive one slot group.

use std::{cell, marker, mem, num, ptr};

pub use owner::Owner;
pub use slots::Slots;

use crate::driver::{
    receive::credit::{Block, error},
    route::indices,
};

mod owner;
mod slots;

type Invariant<T, C> = marker::PhantomData<cell::Cell<(T, C)>>;

#[derive(Clone, Copy)]
pub(super) enum Attachment {
    Active,
    Retired,
}

#[derive(Clone, Copy)]
pub(super) enum State<S: Copy> {
    Idle,
    Held,
    Ready(S),
    Detached,
    DetachedHeld,
}

pub struct Group {
    owners: cell::Cell<num::NonZero<usize>>,
    generation: cell::Cell<num::NonZero<u64>>,
    available: cell::Cell<bool>,
    attachment: cell::Cell<Attachment>,
}

impl Group {
    fn new() -> Self {
        Self {
            owners: cell::Cell::new(num::NonZero::<usize>::MIN),
            generation: cell::Cell::new(num::NonZero::<u64>::MIN),
            available: cell::Cell::new(false),
            attachment: cell::Cell::new(Attachment::Active),
        }
    }

    fn generation(&self) -> error::Generation {
        let epoch = self.generation.get();
        match self.attachment.get() {
            Attachment::Active => error::Generation::Active(epoch),
            Attachment::Retired => error::Generation::Retired(epoch),
        }
    }

    fn release(&self) {
        self.finish(self.owners.get().get() - 1);
    }

    pub(super) fn retire<S: Copy>(&self, entries: &[Entry<S>]) {
        let owners = entries.iter().filter(|entry| entry.is_held()).count();
        self.attachment.set(Attachment::Retired);
        self.finish(owners);
    }

    /// Retains exactly the surviving leases; zero closes this generation.
    fn finish(&self, left: usize) {
        if let Some(rest) = num::NonZero::new(left) {
            self.owners.set(rest);
        } else if let Some(next) = self.generation.get().checked_add(1) {
            self.generation.set(next);
            self.available.set(true);
        }
    }
}

pub struct Entry<S: Copy> {
    pub(super) state: cell::Cell<State<S>>,
}

impl<S: Copy> Entry<S> {
    fn new() -> Self {
        Self {
            state: cell::Cell::new(State::Idle),
        }
    }

    pub(super) fn arm<'a, T: Copy, C>(
        &'a self,
        group: &'a Group,
        context: &'a C,
        target: T,
    ) -> Result<Lease<'a, T, S, C>, error::Arm> {
        match self.state.get() {
            State::Idle => {}
            State::Held | State::Ready(..) => return Err(error::Arm::Busy),
            State::Detached | State::DetachedHeld => return Err(error::Arm::Detached),
        }
        self.state.set(State::Held);
        Ok(Lease {
            entry: self,
            group,
            context,
            target,
            invariant: marker::PhantomData,
        })
    }

    pub(super) fn is_active(&self) -> bool {
        matches!(
            self.state.get(),
            State::Held | State::Ready(..) | State::DetachedHeld
        )
    }

    pub(super) fn is_held(&self) -> bool {
        matches!(self.state.get(), State::Held | State::DetachedHeld)
    }

    pub(super) fn take(&self) -> Option<S> {
        let State::Ready(signal) = self.state.get() else {
            return None;
        };
        self.state.set(State::Idle);
        Some(signal)
    }

    pub(super) fn detach(&self) {
        match self.state.get() {
            State::Idle | State::Ready(..) => self.state.set(State::Detached),
            State::Held => self.state.set(State::DetachedHeld),
            State::Detached | State::DetachedHeld => {}
        }
    }
}

/// Access whose borrow prevents its exact active slot group from retiring.
pub struct Slot<'a, 'owner, T: Copy, S: Copy, C> {
    pub(super) entry: &'owner Entry<S>,
    pub(super) active: &'a Slots<'owner, T, S, C>,
}

/// A stable slot identity that validates its generation before mutation.
pub struct Key<'owner, T: Copy, S: Copy, C> {
    entry: &'owner Entry<S>,
    group: &'owner Group,
    context: &'owner C,
    generation: num::NonZero<u64>,
    invariant: Invariant<T, C>,
}

/// Owns one armed target and its exact slot contribution until consumed.
#[must_use = "dropping a lease cancels the armed slot"]
pub struct Lease<'owner, T: Copy, S: Copy, C> {
    pub(super) entry: &'owner Entry<S>,
    pub(super) group: &'owner Group,
    pub(super) context: &'owner C,
    pub(super) target: T,
    pub(super) invariant: Invariant<T, C>,
}

impl<'owner, T: Copy, S: Copy, C> Slot<'_, 'owner, T, S, C> {
    pub fn key(&self) -> Key<'owner, T, S, C> {
        Key::new(self.entry, &self.active.block, self.active.context)
    }

    pub fn arm(self, target: T) -> Result<Lease<'owner, T, S, C>, error::Arm> {
        self.entry.arm(
            &self.active.block.header().value,
            self.active.context,
            target,
        )
    }

    pub fn is_active(self) -> bool {
        self.entry.is_active()
    }

    /// Whether a live lease still owns the slot, including after detachment.
    pub fn is_held(self) -> bool {
        self.entry.is_held()
    }

    pub fn take(self) -> Option<S> {
        self.entry.take()
    }

    pub fn detach(self) {
        self.entry.detach();
    }
}

impl<'owner, T: Copy, S: Copy, C> Key<'owner, T, S, C> {
    pub(super) fn new(
        entry: &'owner Entry<S>,
        block: &Block<'owner, S>,
        context: &'owner C,
    ) -> Self {
        let group = &block.header().value;
        Self {
            entry,
            group,
            context,
            generation: group.generation.get(),
            invariant: marker::PhantomData,
        }
    }

    pub fn context(self) -> &'owner C {
        self.context
    }

    pub fn arm(self, target: T) -> Result<Lease<'owner, T, S, C>, error::Arm> {
        let observed = self.group.generation();
        if observed != error::Generation::Active(self.generation) {
            return Err(error::Arm::Stale(error::Stale {
                expected: self.generation,
                observed,
            }));
        }
        self.entry.arm(self.group, self.context, target)
    }
}

impl<'owner, T: Copy, S: Copy, C> Lease<'owner, T, S, C> {
    pub fn release(self, signal: S) -> Option<(&'owner C, T)> {
        let lease = self.complete()?;
        lease.entry.state.set(State::Ready(signal));
        Some((lease.context, lease.target))
    }

    pub(super) fn complete(self) -> Option<mem::ManuallyDrop<Self>> {
        let lease = mem::ManuallyDrop::new(self);
        lease.retire()?;
        Some(lease)
    }

    fn retire(&self) -> Option<&'owner Entry<S>> {
        if matches!(self.group.attachment.get(), Attachment::Retired) {
            self.group.release();
            return None;
        }
        if matches!(self.entry.state.get(), State::Held) {
            return Some(self.entry);
        }
        self.entry.state.set(State::Detached);
        None
    }
}

impl<T: Copy, S: Copy, C> Drop for Lease<'_, T, S, C> {
    fn drop(&mut self) {
        if let Some(entry) = self.retire() {
            entry.state.set(State::Idle);
        }
    }
}

impl<T: Copy, S: Copy, C> Clone for Slot<'_, '_, T, S, C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: Copy, S: Copy, C> Copy for Slot<'_, '_, T, S, C> {}

impl<T: Copy, S: Copy, C> Clone for Key<'_, T, S, C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: Copy, S: Copy, C> Copy for Key<'_, T, S, C> {}

impl<T: Copy, S: Copy, C> PartialEq for Key<'_, T, S, C> {
    fn eq(&self, other: &Self) -> bool {
        ptr::eq(self.entry, other.entry) && self.generation == other.generation
    }
}

impl<T: Copy, S: Copy, C> Eq for Key<'_, T, S, C> {}

pub(super) fn select<'a, S: Copy>(
    block: &Block<'a, S>,
    slot: indices::SlotIndex,
) -> Result<&'a Entry<S>, error::Index> {
    block
        .as_slice()
        .get(slot.raw() as usize)
        .ok_or(error::Index {
            requested: slot,
            capacity: block.count(),
        })
}

const _: () = {
    type Target = num::NonZero<u64>;
    type Signal = num::NonZero<u8>;
    type Held<'owner> = Lease<'owner, Target, Signal, usize>;

    assert!(mem::size_of::<Group>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<Entry<Signal>>() == 2);
    assert!(mem::size_of::<Slot<'_, '_, Target, Signal, usize>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Key<'_, Target, Signal, usize>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Held<'_>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Held<'_>>>() == mem::size_of::<Held<'_>>());
};
