use crate::reply::{
    self, layout,
    recv::Accepted,
    retain::pool::{self, wake::Wait},
    usage::{self, Acquire},
};
use dope::core::driver::schedule::ready;
use o3::{
    alloc,
    mem::{self, credit::fair},
};
use std::cell;

pub(in crate::reply) struct Lanes<'region> {
    pub(in crate::reply) credits: pool::raw::Accounts<'region>,
    next: cell::Cell<fair::Axis<3>>,
}

impl<'region> Lanes<'region> {
    pub(in crate::reply) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            credits: pool::raw::Accounts::try_new(layout)?,
            next: cell::Cell::new(fair::Axis::ALL[0]),
        })
    }

    pub(super) fn bind(&self, lane: reply::raw::LaneIndex, target: ready::Target<'region>) {
        let wake = self.credits.wake(lane);
        wake.target.set(Some(target));
        wake.waiting.set(None);
    }

    pub(in crate::reply::retain) fn wake(&self, lane: reply::raw::LaneIndex) {
        if let Some(target) = self.credits.wake(lane).target.get() {
            target.wake();
        }
    }

    pub(super) fn cancel(&self, lane: reply::raw::LaneIndex) {
        self.credits.wake(lane).waiting.set(None);
    }

    pub(in crate::reply) fn cancel_entry(
        &self,
        lane: reply::raw::LaneIndex,
        key: reply::raw::Index,
    ) {
        self.credits.wake(lane).cancel(key);
    }

    pub(super) fn wait_local(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
        self.credits.wake(lane).waiting.set(Some(Wait::Local(key)));
    }

    pub(super) fn wake_local(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
        let wake = self.credits.wake(lane);
        if matches!(wake.waiting.get(), Some(Wait::Local(index)) if index == key) {
            wake.waiting.set(None);
            if let Some(target) = wake.target.get() {
                target.wake();
            }
        }
    }

    pub(super) fn take_waiting<A: mem::raw::Amount<3, usize>, const KINDS: usize>(
        &self,
        lane: reply::raw::LaneIndex,
        key: reply::raw::Index,
        amount: A,
        accepted: [Option<Accepted>; KINDS],
    ) -> Result<(), Acquire> {
        let (wake, source) = self.credits.lane(lane);
        let Err(fault) = source.try_acquire(amount) else {
            wake.cancel(key);
            return Ok(());
        };
        if let fair::Cause::Exhausted { axis, .. } = fault
            && (KINDS == 0 || matches!(accepted[0], Some(Accepted::Payload | Accepted::Unit)))
        {
            wake.waiting.set(Some(Wait::Credit(key, amount.get())));
            self.queue_need(lane, source.shortages(amount, Some(axis)));
            return Err(Acquire::new(fault));
        }
        wake.cancel(key);
        Err(match Acquire::new(fault) {
            Acquire::Backpressure(cause) => Acquire::Capacity(usage::Capacity::Unavailable(cause)),
            cause => cause,
        })
    }

    fn queue_need(&self, lane: reply::raw::LaneIndex, missing: [bool; 3]) {
        for (axis, short) in fair::Axis::ALL.into_iter().zip(missing) {
            if short {
                self.credits.queue(axis, lane);
            }
        }
    }

    pub(in crate::reply::retain) fn has_pending(&self) -> bool {
        self.credits
            .chains
            .iter()
            .any(pool::raw::Round::has_pending)
    }

    /// Examines at most one waiter under the arena's already-consumed permit.
    /// Refunds request a subsequent round without restarting the current one.
    pub(in crate::reply) fn advance(&self) {
        let mut part = self.next.get();
        for _ in 0..3 {
            let lane = self.credits.advance(part);
            let index = part.index() + 1;
            part = fair::Axis::ALL[if index == 3 { 0 } else { index }];
            let Some(lane) = lane else {
                continue;
            };
            self.next.set(part);
            let (wake, source) = self.credits.lane(lane);
            let Some(Wait::Credit(_, request)) = wake.waiting.get() else {
                return;
            };
            let missing = source.shortages(request, None);
            if missing.contains(&true) {
                self.queue_need(lane, missing);
            } else if let Some(target) = wake.target.get() {
                wake.waiting.set(None);
                target.wake();
            }
            return;
        }
    }
}
