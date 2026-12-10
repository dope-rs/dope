use std::{marker, mem, task, time};

use vacancy::Vacancy;

use crate::driver::schedule::{
    clock::{
        self,
        timer::{
            self,
            heap::{self, IDLE, Lease, Minimum, State},
        },
    },
    ready::{wake, wake::resident::slot},
};

pub(in crate::driver::schedule::clock::timer::heap) mod vacancy;

/// Branded operational view over one persistent leased heap store.
pub struct Min<'a, 'id, P: Ord, R, Tag = ()> {
    core: &'a mut heap::raw::Core<P, R>,
    brand: marker::PhantomData<fn(&'id Tag) -> &'id Tag>,
}

impl<'a, 'id, P: Ord, R, Tag> Min<'a, 'id, P, R, Tag> {
    pub(super) fn new(core: &'a mut heap::raw::Core<P, R>) -> Self {
        Self {
            core,
            brand: marker::PhantomData,
        }
    }

    /// Returns exclusive proof that one resident slot is available.
    pub fn vacancy(&mut self) -> Option<Vacancy<'_, 'id, P, R, Tag>> {
        Some(Vacancy {
            vacant: self.core.free()?,
            brand: marker::PhantomData,
        })
    }

    /// Releases one resident and any armed priority in constant or logarithmic time.
    pub fn release(&mut self, lease: Lease<'id, Tag>) -> R {
        self.remove(lease).0
    }

    pub(in crate::driver::schedule::clock::timer) fn remove(
        &mut self,
        lease: Lease<'id, Tag>,
    ) -> (R, Option<P>) {
        self.core.release(lease.slot())
    }

    pub fn state(&self, lease: &Lease<'id, Tag>) -> State<&P> {
        match self.core.phase(lease.slot()) {
            State::Armed(position) => State::Armed(self.core.priority_at(position)),
            State::Idle => State::Idle,
            State::Fired => State::Fired,
        }
    }

    pub fn priority(&self, lease: &Lease<'id, Tag>) -> Option<&P> {
        match self.state(lease) {
            State::Armed(priority) => Some(priority),
            State::Idle | State::Fired => None,
        }
    }

    pub fn resident(&self, lease: &Lease<'id, Tag>) -> &R {
        self.core.resident(lease.slot())
    }

    /// Arms or reprioritizes while destroying the replaced priority.
    pub fn set(&mut self, lease: &Lease<'id, Tag>, prio: P) {
        self.core.set::<true>(lease.slot(), prio);
    }

    /// Disarms while destroying the removed priority.
    pub fn clear(&mut self, lease: &Lease<'id, Tag>) {
        self.core.clear(lease.slot());
    }

    pub fn minimum(&mut self) -> Option<Minimum<'_, P, R>> {
        Some(Minimum {
            root: self.core.root()?,
        })
    }

    pub fn peek(&self) -> Option<&P> {
        self.core.peek()
    }
}

impl<'d> Min<'_, 'd, time::Instant, slot::Slot, timer::Tag> {
    pub(in crate::driver::schedule::clock::timer) fn due(
        &mut self,
        now: time::Instant,
    ) -> Option<Minimum<'_, time::Instant, slot::Slot>> {
        let minimum = self.minimum()?;
        (*minimum.priority() <= now).then_some(minimum)
    }

    pub(in crate::driver::schedule::clock::timer) fn arm_alarm<const REPLACE: bool>(
        &mut self,
        slot: &Lease<'d, timer::Tag>,
        due: time::Instant,
        wake: &wake::Waker<'d>,
    ) {
        self.resident(slot).set(*wake.key());
        self.core.set::<REPLACE>(slot.slot(), due);
    }

    pub(in crate::driver::schedule::clock::timer) fn clear_alarm(
        &mut self,
        slot: &Lease<'d, timer::Tag>,
    ) {
        self.clear(slot);
        self.resident(slot).clear();
    }

    pub(in crate::driver::schedule::clock::timer) fn poll_clear(
        &mut self,
        lease: &Lease<'d, timer::Tag>,
        clock: clock::Clock<'_, 'd>,
    ) -> task::Poll<()> {
        let slot = lease.slot();
        let due = match self.core.phase(slot) {
            State::Idle => return task::Poll::Pending,
            State::Fired => true,
            State::Armed(pos) => {
                self.core.resident(slot).clear();
                self.core.remove_at(pos).1 <= clock.now().into_raw()
            }
        };
        self.core.write_state(slot, IDLE);
        if due {
            task::Poll::Ready(())
        } else {
            task::Poll::Pending
        }
    }

    pub(in crate::driver::schedule::clock::timer) fn poll_alarm<S: timer::Start<'d>>(
        &mut self,
        lease: &Lease<'d, timer::Tag>,
        now: clock::Moment<'d>,
        target: &wake::Waker<'d>,
        start: &S,
    ) -> task::Poll<()> {
        let slot = lease.slot();
        match self.core.phase(slot) {
            State::Idle => {
                let due = if S::RELATIVE {
                    now.clamp_add(start.delay())
                } else {
                    let Some(due) = start.deadline() else {
                        return task::Poll::Pending;
                    };
                    due
                };
                if due <= now {
                    return task::Poll::Ready(());
                }
                self.core.insert(slot, due.into_raw());
            }
            State::Armed(position) if *self.core.priority_at(position) > now.into_raw() => {}
            phase @ (State::Armed(_) | State::Fired) => {
                if let State::Armed(position) = phase {
                    self.core.remove_at(position);
                    self.core.resident(slot).clear();
                }
                self.core.write_state(slot, IDLE);
                return task::Poll::Ready(());
            }
        }
        self.core.resident(slot).set(*target.key());
        task::Poll::Pending
    }
}

const _: () = {
    assert!(mem::size_of::<Min<'_, '_, u8, u8>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Min<'_, '_, u8, u8>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Min<'_, '_, u8, u8>>>() == mem::size_of::<usize>());
};
