use crate::reply::{
    self, layout, recv,
    retain::{
        grant::amounts,
        pool::{self, wake::Wait},
    },
    usage::{self, Acquire},
};
use dope::core::driver::schedule::ready;
use o3::{
    alloc,
    mem::{self, credit::fair},
};
use std::{cell, num};

const DATA: fair::Axis<3> = fair::Axis::<3>::ALL[0];
const VALUES: fair::Axis<3> = fair::Axis::<3>::ALL[1];
const BYTES: fair::Axis<3> = fair::Axis::<3>::ALL[2];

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
            next: cell::Cell::new(DATA),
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

    pub(super) fn cancel_entry(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
        self.credits.wake(lane).cancel(key);
    }

    pub(super) fn wait_local(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
        self.credits
            .wake(lane)
            .waiting
            .set(Some(Wait { key, request: None }));
    }

    pub(super) fn wake_local(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
        let wake = self.credits.wake(lane);
        if wake
            .waiting
            .get()
            .is_some_and(|wait| wait.key == key && wait.request.is_none())
        {
            wake.waiting.set(None);
            if let Some(target) = wake.target.get() {
                target.wake();
            }
        }
    }

    pub(super) fn take_waiting<A, const KINDS: usize>(
        &self,
        lane: reply::raw::LaneIndex,
        key: reply::raw::Index,
        amount: A,
        accepted: [Option<recv::Accepted>; KINDS],
    ) -> Result<(), Acquire>
    where
        A: mem::raw::Amount<3, usize> + Into<amounts::Requested>,
    {
        let (wake, source) = self.credits.lane(lane);
        match source.try_acquire(amount) {
            Ok(()) => {
                wake.cancel(key);
                Ok(())
            }
            Err(cause) => {
                let cause = match Acquire::new(cause) {
                    Acquire::Backpressure(cause)
                        if KINDS != 0
                            && !matches!(
                                accepted[0],
                                Some(recv::Accepted::Payload | recv::Accepted::Unit)
                            ) =>
                    {
                        Acquire::Capacity(usage::Capacity::Unavailable(cause))
                    }
                    cause => cause,
                };
                match cause {
                    Acquire::Capacity(_) => wake.cancel(key),
                    Acquire::Backpressure(_) => {
                        let request = amount.into();
                        wake.waiting.set(Some(Wait {
                            key,
                            request: Some(request),
                        }));
                        self.queue_need(lane, amount);
                    }
                }
                Err(cause)
            }
        }
    }

    fn queue_need<A: mem::raw::Amount<3, usize>>(&self, lane: reply::raw::LaneIndex, amount: A) {
        let source = self.credits.state(lane);
        let [data, values, bytes] = amount.get();
        if data != 0 && !source.can_acquire(amounts::Data) {
            self.credits.queue(DATA, lane);
        }
        if let Some(values) = num::NonZero::<usize>::new(values)
            && !source.can_acquire(amounts::Units::<false>(values))
        {
            self.credits.queue(VALUES, lane);
        }
        if let Some(bytes) = num::NonZero::<usize>::new(bytes)
            && !source.can_acquire(amounts::Units::<true>(bytes))
        {
            self.credits.queue(BYTES, lane);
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
        for _ in 0..3 {
            let part = self.next.get();
            self.next.set(fair::Axis::ALL[(part.index() + 1) % 3]);
            let Some(lane) = self.credits.advance(part) else {
                continue;
            };
            let wake = self.credits.wake(lane);
            let Some(Wait {
                request: Some(request),
                ..
            }) = wake.waiting.get()
            else {
                return;
            };
            if self.credits.state(lane).can_acquire(request)
                && let Some(target) = wake.target.get()
            {
                wake.waiting.set(None);
                target.wake();
                return;
            }
            self.queue_need(lane, request);
            return;
        }
    }
}
