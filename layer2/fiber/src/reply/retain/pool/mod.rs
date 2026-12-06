//! Reply resource ownership, fair lanes, and retained entry slots.

use crate::reply::{
    self, Length, layout,
    retain::{
        self,
        grant::payload,
        pool::{self, state::Resident},
    },
};
use o3::{
    alloc::tail,
    depot,
    mem::{self, Lease, Return, rc},
};
use std::{cell, marker::PhantomData, mem::size_of, num::NonZero};

mod credits;
mod lane;
mod owner;
pub(in crate::reply) mod raw;
mod state;
mod wake;

pub(in crate::reply) use credits::{Lanes, Registration, Slots};
pub(in crate::reply) use lane::Lane;
pub(in crate::reply) use owner::{Owner, Payload};

/// Complete owner of reply credits, wake topology, and retained entry state.
pub(crate) struct Storage<'region> {
    storage: tail::raw::Block<Core<'region>, Resident, NonZero<u32>>,
}

impl<'region> Storage<'region> {
    pub(in crate::reply) fn new<const ONE: bool>(
        layout: layout::Layout<ONE>,
        slots: Slots<'region>,
        memory: tail::raw::Uninit<Core<'region>, Resident, NonZero<u32>>,
    ) -> Self {
        let storage = memory.fill(
            Core {
                lanes: Lanes::new(slots),
                retiring: pool::raw::Queue::new(),
                released: pool::raw::Queue::new(),
                limit: layout.limit(),
            },
            |_, index| {
                // SAFETY: the exact initialized tail index belongs to this arena layout.
                Resident::new(unsafe { depot::raw::Compact::from_raw(index) })
            },
        );
        Self { storage }
    }

    pub(in crate::reply) fn shared(&self) -> usize {
        self.lanes().credits.shared_slots()[0]
    }

    pub(in crate::reply) fn used(&self) -> Length {
        self.lanes().credits.used_entries()
    }

    pub(in crate::reply) fn has_pending(&self) -> bool {
        self.lanes().has_pending()
    }

    pub(in crate::reply) fn advance(&self) {
        self.lanes().advance();
    }

    pub(in crate::reply) fn lanes(&self) -> &Lanes<'region> {
        &tail::raw::View::new(&self.storage).header().lanes
    }

    pub(in crate::reply) unsafe fn key(&self, index: reply::raw::Index) -> Key<'_, 'region> {
        Key {
            resident: unsafe {
                tail::raw::Resident::new(tail::raw::View::new(&self.storage), index.get() as u32)
            },
        }
    }

    pub(in crate::reply) fn pop_released(&self) -> Option<Released<'_>> {
        let view = tail::raw::View::new(&self.storage);
        let (index, entry) = view.header().released.pop(view.as_slice())?;
        entry.life.settle();
        Some(Released {
            index,
            owner: PhantomData,
        })
    }

    pub(in crate::reply) fn defer(&self, retired: reply::raw::Retired) {
        let view = tail::raw::View::new(&self.storage);
        view.header()
            .retiring
            .push_retired(view.as_slice(), retired);
    }

    pub(in crate::reply) fn pop_retired(&self) -> Option<reply::raw::Retired> {
        let view = tail::raw::View::new(&self.storage);
        let (index, _) = view.header().retiring.pop(view.as_slice())?;
        Some(reply::raw::Retired::new(index))
    }

    pub(in crate::reply) fn has_retired(&self) -> bool {
        let core = tail::raw::View::new(&self.storage).header();
        !core.retiring.is_empty() || !core.released.is_empty()
    }
}

impl Drop for Storage<'_> {
    fn drop(&mut self) {
        let (core, entries) = self.storage.parts_mut();
        for entry in entries {
            let source = core.lanes.credits.state(entry.lane());
            if let Some(amount) = entry.values.take() {
                // SAFETY: the final owner retains this entry's original accounted amount.
                unsafe { source.release(amount) };
            }
            if let Some(amount) = entry.bytes.take() {
                // SAFETY: the final owner retains this entry's original accounted amount.
                unsafe { source.release(amount) };
            }
        }
    }
}

pub(in crate::reply) struct Core<'region> {
    lanes: Lanes<'region>,
    retiring: pool::raw::Queue,
    released: pool::raw::Queue,
    limit: layout::Limit,
}

struct Parts<'arena, 'region> {
    core: &'arena Core<'region>,
    active: Active<'arena, 'region>,
    states: &'arena [Resident],
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::reply) struct Key<'arena, 'region> {
    resident: tail::raw::Resident<'arena, Core<'region>, Resident, NonZero<u32>>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::reply::retain) struct Active<'arena, 'region> {
    key: Key<'arena, 'region>,
}

pub(in crate::reply) struct Released<'arena> {
    index: reply::raw::Index,
    owner: PhantomData<&'arena Resident>,
}

impl Released<'_> {
    pub(in crate::reply) const fn index(&self) -> reply::raw::Index {
        self.index
    }
}

pub struct LeaseEdge<'arena, 'region, A> {
    active: Active<'arena, 'region>,
    amount: PhantomData<A>,
}

impl<'arena, 'region> Key<'arena, 'region> {
    pub(in crate::reply) fn bind(self, lane: reply::raw::LaneIndex) {
        self.state().lane.set(lane);
    }

    pub(in crate::reply) fn state(self) -> &'arena Resident {
        self.resident.get()
    }

    pub(in crate::reply) fn source(self) -> &'arena retain::raw::State {
        self.parts().core.lanes.credits.state(self.state().lane())
    }

    fn activate(self) -> Active<'arena, 'region> {
        self.state().life.activate();
        Active { key: self }
    }

    pub(in crate::reply) fn is_vacant(self) -> bool {
        self.state().life.is_vacant()
    }

    pub(in crate::reply) fn retire(self) {
        if !self.state().life.is_vacant() {
            Active { key: self }.retire();
        }
    }

    pub(in crate::reply) fn cancel_entry(self, lane: reply::raw::LaneIndex) {
        self.parts()
            .core
            .lanes
            .cancel_entry(lane, self.state().index());
    }

    pub(in crate::reply) fn defer_retire(self) {
        let parts = self.parts();
        parts
            .core
            .retiring
            .push(parts.states, self.state().index(), self.state());
        parts.core.lanes.wake(self.state().lane());
    }

    pub(in crate::reply) unsafe fn release_slot(self) {
        unsafe { self.parts().core.lanes.credits.release_slot(self.source()) };
    }

    fn parts(self) -> Parts<'arena, 'region> {
        // SAFETY: Resident's immutable ordinal is exactly the one used to bind
        // this resident; the original allocation provenance and lifetime survive.
        let view = unsafe { self.resident.view(self.state().index().get() as u32) };
        let states = view.as_slice();
        let core = view.header();
        Parts {
            core,
            active: Active { key: self },
            states,
        }
    }
}

impl<'arena, 'region> Active<'arena, 'region> {
    fn state(self) -> &'arena Resident {
        self.key.state()
    }

    fn try_bytes(self) -> Result<retain::Bytes<'arena, 'region>, rc::Error> {
        self.state().bytes.try_hold()?;
        Ok(retain::Bytes::new(self))
    }

    pub(in crate::reply::retain) fn try_share(self) -> Result<Self, rc::Error> {
        self.state().bytes.try_retain()?;
        Ok(self)
    }

    pub(in crate::reply::retain) fn drop_bytes(self) {
        let Some(amount) = self.state().bytes.release() else {
            return;
        };
        let parts = self.key.parts();
        // SAFETY: the final byte edge consumes its entry's stored amount.
        unsafe { parts.core.lanes.release_data(self.key.source(), amount) };
        parts.finish();
    }

    fn try_values(self) -> Result<retain::Values<'arena, 'region>, rc::Error> {
        self.state().values.try_hold()?;
        Ok(retain::Values::new(self))
    }

    pub(in crate::reply::retain) fn drop_values(self) {
        let Some(amount) = self.state().values.release() else {
            return;
        };
        let parts = self.key.parts();
        // SAFETY: the final value edge consumes its entry's stored amount.
        unsafe { parts.core.lanes.release_data(self.key.source(), amount) };
        parts.finish();
    }

    fn retire(self) {
        let state = self.state();
        let retained = state.is_active();
        state.life.retire(retained);
    }
}

impl<A: mem::raw::Amount<3, usize>> Return for LeaseEdge<'_, '_, A> {
    type Item = A;

    fn return_item(self, amount: Self::Item) {
        let parts = self.active.key.parts();
        // SAFETY: the sealed Lease returns its unchanged original amount once.
        unsafe {
            parts
                .core
                .lanes
                .release_data(self.active.key.source(), amount)
        };
        if self.active.state().leases.release() == rc::Release::Last {
            parts.finish();
        }
    }
}

const _: [(); size_of::<Storage<'_>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Key<'_, '_>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Option<Key<'_, '_>>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Active<'_, '_>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Released<'_>>()] = [(); size_of::<reply::raw::Index>()];
const _: [(); size_of::<LeaseEdge<'_, '_, payload::Failure>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Lease<LeaseEdge<'_, '_, payload::Failure>>>()] =
    [(); 3 * size_of::<usize>()];

impl<'arena, 'region> Key<'arena, 'region> {
    pub(in crate::reply) fn release_data<A: mem::raw::Amount<3, usize>>(&self, amount: A) {
        self.return_data(amount);
        let lanes = &self.parts().core.lanes;
        lanes.wake_local(self.state().lane(), self.state().index());
    }

    pub(in crate::reply) fn return_data<A: mem::raw::Amount<3, usize>>(&self, amount: A) {
        // SAFETY: callers consume original members from this unchanged source.
        unsafe { self.parts().core.lanes.release_data(self.source(), amount) };
    }

    pub(in crate::reply) fn try_lease<A: mem::raw::Amount<3, usize>>(
        &self,
        amount: A,
    ) -> Result<mem::Lease<LeaseEdge<'arena, 'region, A>>, rc::Error> {
        let active = self.activate();
        active.state().leases.try_hold()?;
        Ok(mem::Lease::new(
            LeaseEdge {
                active,
                amount: PhantomData,
            },
            amount,
        ))
    }

    pub(in crate::reply) fn try_hold(
        &self,
        amount: payload::Failure,
    ) -> Result<retain::Held<'arena, 'region>, rc::Error> {
        Ok(match amount.split() {
            payload::Class::Zero => retain::Held::empty(),
            payload::Class::Values(amount) => {
                let active = self.activate();
                let credit = active.try_values()?;
                // SAFETY: the new edge and unchanged member share this entry's source.
                unsafe { active.state().values.activate(amount) };
                retain::Held {
                    bytes: None,
                    values: Some(credit),
                }
            }
            payload::Class::Bytes(amount) => {
                let active = self.activate();
                let credit = active.try_bytes()?;
                // SAFETY: the new edge and unchanged member share this entry's source.
                unsafe { active.state().bytes.activate(amount) };
                retain::Held {
                    bytes: Some(credit),
                    values: None,
                }
            }
            payload::Class::Both(values, bytes) => {
                let active = self.activate();
                let held = retain::Held {
                    values: Some(active.try_values()?),
                    bytes: Some(active.try_bytes()?),
                };
                // SAFETY: both holds succeeded before either amount is transferred.
                unsafe {
                    active.state().values.activate(values);
                    active.state().bytes.activate(bytes);
                }
                held
            }
        })
    }
}

#[derive(Clone, Copy)]
enum LifeState {
    Vacant,
    Active,
    Retired,
    Queued,
}

#[repr(transparent)]
struct Life(cell::Cell<LifeState>);

impl Life {
    const fn new() -> Self {
        Self(cell::Cell::new(LifeState::Vacant))
    }

    fn activate(&self) {
        if let LifeState::Vacant = self.0.get() {
            self.0.set(LifeState::Active);
        }
    }

    fn retire(&self, retained: bool) {
        match self.0.get() {
            LifeState::Vacant | LifeState::Queued => {}
            LifeState::Active | LifeState::Retired => {
                self.0.set(if retained {
                    LifeState::Retired
                } else {
                    LifeState::Vacant
                });
            }
        }
    }

    fn is_vacant(&self) -> bool {
        matches!(self.0.get(), LifeState::Vacant)
    }

    fn settle(&self) {
        self.0.set(LifeState::Vacant);
    }
}

impl Parts<'_, '_> {
    fn finish(&self) {
        let state = self.active.state();
        if state.is_active() || !matches!(state.life.0.get(), LifeState::Retired) {
            return;
        }
        state.life.0.set(LifeState::Queued);
        self.core.released.push(self.states, state.index(), state);
        self.core.lanes.wake(state.lane());
    }
}

const _: [(); size_of::<Life>()] = [(); size_of::<u8>()];
