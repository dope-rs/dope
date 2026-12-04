//! Owner-bound access to one reply resource lane.

use crate::reply::{
    self,
    retain::{
        grant::{entries, payload},
        pool::Storage,
    },
    usage::amount,
};
use dope::core::driver::schedule::ready;
use o3::mem;
use std::mem::size_of;
#[derive(Clone, Copy)]
pub(in crate::reply) struct Lane<'arena, 'region: 'arena> {
    pool: &'arena Storage<'region>,
    index: reply::raw::LaneIndex,
}

impl<'arena, 'region> Lane<'arena, 'region> {
    pub(in crate::reply::retain::pool) const fn pool(self) -> &'arena Storage<'region> {
        self.pool
    }

    pub(in crate::reply) const fn new<
        D,
        A: amount::Amount,
        E,
        K,
        const ONE: bool,
        const KINDS: usize,
    >(
        lane: reply::raw::Lane<'arena, 'region, D, A, E, K, ONE, KINDS>,
    ) -> Self {
        Self {
            pool: &lane.arena.backing.resources,
            index: lane.index,
        }
    }

    pub(in crate::reply) fn bind(self, target: ready::Target<'region>) {
        self.pool.lanes().bind(self.index, target);
    }

    pub(in crate::reply) const fn index(self) -> reply::raw::LaneIndex {
        self.index
    }

    pub(in crate::reply) fn can_admit(self) -> bool {
        self.pool
            .lanes()
            .credits
            .state(self.index)
            .can_admit(mem::raw::Amount::get(entries::Unit))
    }

    pub(in crate::reply) fn has_reserve(self) -> bool {
        self.pool.lanes().credits.state(self.index).has_reserve()
    }

    /// # Safety
    /// The original Reservation consumes its unchanged source and amount once.
    pub(in crate::reply) unsafe fn release(self, amount: payload::Failure) {
        let lanes = self.pool.lanes();
        unsafe { lanes.release_data(lanes.credits.state(self.index), amount) };
        if lanes.has_pending() {
            lanes.wake(self.index);
        }
    }

    pub(in crate::reply) fn defer(self, retired: reply::raw::Retired) {
        self.pool.defer(retired);
        self.wake();
    }

    pub(in crate::reply) fn wake(self) {
        self.pool.lanes().wake(self.index);
    }

    pub(in crate::reply) fn cancel(self) {
        self.pool.lanes().cancel(self.index);
    }
}

const _: [(); size_of::<Lane<'_, '_>>()] = [(); 2 * size_of::<usize>()];
