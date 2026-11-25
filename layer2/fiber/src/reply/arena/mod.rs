//! Bounded reply storage and lane access.

use std::{cell, num::NonZero};

use dope::core::driver::schedule::app;
use o3::{alloc, base::cell::region, depot::{self, arena::slab, capacity}};

use crate::reply::{
    Length, arena::state::Advance, usage::Footprint,
};

pub(in crate::reply) mod backing;
pub(in crate::reply) mod lanes;
pub(in crate::reply) mod progress;
pub(in crate::reply) mod state;

use backing::Backing;
use lanes::{Error, Lane, LaneIndex, Released};
use progress::Work;

pub struct Arena<'d, D: Footprint, E = D, K = ()> {
    pub(in crate::reply) slots: slab::Store<state::Entry<'d, E, K>, state::EntryTag>,
    pub(in crate::reply) order: region::Value<region::Identity<'d>, state::order::Queues>,
    pub(in crate::reply) backing: Backing<'d, D>,
    lanes: NonZero<u32>,
    next: cell::Cell<Retirement>,
}

#[derive(Clone, Copy)]
enum Retirement {
    Released,
    Entry,
}

impl Retirement {
    const fn next(self) -> Self {
        match self {
            Self::Released => Self::Entry,
            Self::Entry => Self::Released,
        }
    }
}

impl<'d, D: Footprint, E, K> Arena<'d, D, E, K> {
    pub const fn capacity(&self) -> NonZero<u32> {
        self.lanes
    }

    pub fn lane<'s>(
        physical: depot::raw::Proof<(&'s Self, LaneIndex), capacity::Physical>,
    ) -> Lane<'s, 'd, D, E, K> {
        let (arena, index) = physical.into_inner();
        Lane { arena, index }
    }

    pub fn try_lane(&self, index: LaneIndex) -> Result<Lane<'_, 'd, D, E, K>, Error> {
        let index = LaneIndex::try_within(index, self.lanes)?;
        Ok(Lane { arena: self, index })
    }

    pub fn work(&self) -> Work {
        if self.backing.resources.has_retirements() || self.backing.resources.has_pending() {
            Work::Pending
        } else {
            Work::Idle
        }
    }

    fn advance(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Released> {
        self.backing.resources.advance();
        for _ in 0..2 {
            let next = self.next.get();
            self.next.set(next.next());
            match next {
                Retirement::Released => {
                    if let Some(released) = self.backing.resources.pop_released() {
                        return self.retained(token, released).map(Released::new);
                    }
                }
                Retirement::Entry => {
                    if let Some(released) = self.retire_entry(token) {
                        return released;
                    }
                }
            }
        }
        None
    }

    fn retire_entry(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Option<Released>> {
        let resources = &self.backing.resources;
        let retired = resources.pop_retired()?;
        Some(match self.retire(token, retired) {
            Advance::Draining(retired) => {
                resources.defer(retired);
                None
            }
            Advance::Complete(lane) => lane.map(Released::new),
        })
    }

    pub fn maintain(
        &self,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Released> {
        if matches!(self.work(), Work::Idle) {
            return None;
        }
        let _permit = work.permit()?;
        self.advance(token)
    }

    pub fn pick_active(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Lane<'_, 'd, D, E, K>> {
        let order = token.borrow_mut(&self.order);
        let index = if self.backing.resources.shared() != 0 {
            order.next::<0>()
        } else {
            order.next::<1>()
        }?;
        Some(Lane { arena: self, index })
    }

    pub fn inflight(&self) -> Length {
        self.backing.resources.used()
    }

    pub fn is_exhausted(&self) -> bool {
        self.slots.remaining().get() == 0
    }
}

impl<'region, D: Footprint> crate::reply::Storage<'region, D> {
    pub fn try_arena<E, K>(self) -> Result<Arena<'region, D, E, K>, alloc::Error> {
        let Self { backing, layout, proof } = self;
        let slots = slab::Store::try_new(capacity::Count::new(layout.entries().get()))?;
        let order = proof.bind(state::order::Queues::try_new(layout)?);
        let lanes = layout.lane_count();
        Ok(Arena {
            slots,
            order,
            backing,
            lanes,
            next: cell::Cell::new(Retirement::Released),
        })
    }
}
