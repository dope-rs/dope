//! Owner-bound access to one reply resource lane.

use dope::core::driver::schedule::ready;
use o3::mem;

use crate::reply::{
    self, LaneIndex,
    retain::{
        self,
        grant::{entries, payload},
        pool::{Acquire, Pool},
    },
    usage,
};

#[derive(Clone, Copy)]
pub(in crate::reply) struct Lane<'arena, 'region: 'arena> {
    pool: &'arena Pool<'region>,
    index: LaneIndex,
}

impl<'arena, 'region> Lane<'arena, 'region> {
    pub(in crate::reply::retain::pool) const fn pool(self) -> &'arena Pool<'region> {
        self.pool
    }

    pub(in crate::reply) const fn new<
        D,
        A: usage::amount::Amount,
        E,
        K,
        const ONE: bool,
        const KINDS: usize,
    >(
        lane: reply::Lane<'arena, 'region, D, A, E, K, ONE, KINDS>,
    ) -> Self {
        Self {
            pool: &lane.arena.backing.resources,
            index: lane.index,
        }
    }

    pub(in crate::reply) fn bind(self, target: ready::Target<'region>) {
        self.pool.lanes().bind(self.index, target);
    }

    pub(in crate::reply) const fn index(self) -> LaneIndex {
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

    pub(in crate::reply) fn try_reserve(
        self,
        usage: usage::Usage,
    ) -> Result<retain::Reservation<'arena, 'region>, usage::Capacity> {
        let source = self.pool.lanes().credits.state(self.index);
        let amount = payload::Failure::new(usage);
        source
            .try_acquire(amount)
            .map_err(|cause| match Acquire::new(cause) {
                Acquire::Capacity(cause) => cause,
                Acquire::Backpressure(cause) => usage::Capacity::Unavailable(cause),
            })?;
        Ok(retain::Reservation { lane: self, amount })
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

    pub(in crate::reply) fn wake(self) {
        self.pool.lanes().wake(self.index);
    }

    pub(in crate::reply) fn cancel(self) {
        self.pool.lanes().cancel(self.index);
    }
}

const _: [(); std::mem::size_of::<Lane<'static, 'static>>()] =
    [(); 2 * std::mem::size_of::<usize>()];
