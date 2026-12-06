//! Reusable exact slots whose linear leases may outlive one slot group.

use std::{marker, mem, num, ptr};

pub use owner::Owner;
pub use slots::Slots;

use crate::driver::receive::credit::{
    error,
    sealed::groups::{Entry, Group},
};

mod owner;
mod slots;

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

/// Access whose borrow prevents its exact active slot group from retiring.
pub struct Slot<'a, 'owner, T: Copy, S: Copy, C> {
    pub(super) entry: &'owner Entry<T, S, C>,
    pub(super) active: marker::PhantomData<&'a Slots<'owner, T, S, C>>,
}

/// A stable slot identity that validates its generation before mutation.
pub struct Key<'owner, T: Copy, S: Copy, C> {
    entry: &'owner Entry<T, S, C>,
    generation: num::NonZero<u64>,
}

/// Owns one armed target and its exact slot contribution until consumed.
#[must_use = "dropping a lease cancels the armed slot"]
pub struct Lease<'owner, T: Copy, S: Copy, C> {
    pub(super) entry: &'owner Entry<T, S, C>,
    pub(super) target: T,
}

impl<'owner, T: Copy, S: Copy, C> Slot<'_, 'owner, T, S, C> {
    pub fn key(&self) -> Key<'owner, T, S, C> {
        Key {
            entry: self.entry,
            generation: self.entry.header().generation.get(),
        }
    }

    pub fn arm(self, target: T) -> Result<Lease<'owner, T, S, C>, error::Arm> {
        self.entry.arm(target)
    }

    pub fn is_active(self) -> bool {
        matches!(
            self.entry.state.get(),
            State::Held | State::Ready(..) | State::DetachedHeld
        )
    }

    /// Whether a live lease still owns the slot, including after detachment.
    pub fn is_held(self) -> bool {
        matches!(self.entry.state.get(), State::Held | State::DetachedHeld)
    }

    pub fn take(self) -> Option<S> {
        let State::Ready(signal) = self.entry.state.get() else {
            return None;
        };
        self.entry.state.set(State::Idle);
        Some(signal)
    }

    pub fn detach(self) {
        match self.entry.state.get() {
            State::Idle | State::Ready(..) => self.entry.state.set(State::Detached),
            State::Held => self.entry.state.set(State::DetachedHeld),
            State::Detached | State::DetachedHeld => {}
        }
    }
}

impl<'owner, T: Copy, S: Copy, C> Key<'owner, T, S, C> {
    pub fn context(self) -> &'owner C {
        self.entry.header().context()
    }

    pub fn arm(self, target: T) -> Result<Lease<'owner, T, S, C>, error::Arm> {
        let group = self.entry.header();
        let observed = group.generation();
        if observed != error::Generation::Active(self.generation) {
            return Err(error::Arm::Stale(error::Stale {
                expected: self.generation,
                observed,
            }));
        }
        self.entry.arm(target)
    }
}

impl<'owner, T: Copy, S: Copy, C> Lease<'owner, T, S, C> {
    pub fn release(self, signal: S) -> Option<(&'owner C, T)> {
        let this = mem::ManuallyDrop::new(self);
        let group = this.finish(State::Ready(signal))?;
        Some((group.context(), this.target))
    }

    fn finish(&self, next: State<S>) -> Option<&'owner Group<C>> {
        let entry = self.entry;
        let group = entry.header();
        if matches!(group.attachment.get(), Attachment::Retired) {
            group.release();
            return None;
        }
        let attached = matches!(entry.state.get(), State::Held);
        entry
            .state
            .set(if attached { next } else { State::Detached });
        attached.then_some(group)
    }
}

impl<T: Copy, S: Copy, C> Drop for Lease<'_, T, S, C> {
    fn drop(&mut self) {
        let _ = self.finish(State::Idle);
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

const _: () = {
    assert!(
        mem::size_of::<Entry<num::NonZero<u64>, num::NonZero<u8>, usize>>()
            == 2 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Slot<'_, '_, num::NonZero<u64>, num::NonZero<u8>, usize>>()
            == mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Key<'_, num::NonZero<u64>, num::NonZero<u8>, usize>>()
            == 2 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Lease<'_, num::NonZero<u64>, num::NonZero<u8>, usize>>()
            == 2 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Option<Lease<'_, num::NonZero<u64>, num::NonZero<u8>, usize>>>()
            == 2 * mem::size_of::<usize>()
    );
};
