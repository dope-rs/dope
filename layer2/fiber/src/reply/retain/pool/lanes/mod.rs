use std::{
    cell,
    mem::{needs_drop, size_of},
    num,
    num::NonZero,
};

use dope::core::driver::schedule::ready;
use o3::{
    alloc,
    alloc::tail,
    depot::arena::linked::fifo::ends,
    mem,
    mem::credit::fair,
};
use wake::{Wait, Wake};

use crate::reply::{
    LaneIndex, Length,
    arena::state::Index,
    layout, recv, retain,
    retain::{
        grant::{entries, payload},
        pool,
        pool::Acquire,
    },
    usage,
};

mod wake;

const DATA: fair::Axis<3> = fair::Axis::<3>::ALL[0];
const VALUES: fair::Axis<3> = fair::Axis::<3>::ALL[1];
const BYTES: fair::Axis<3> = fair::Axis::<3>::ALL[2];

pub(super) struct Lanes<'region> {
    pub(super) credits: Credits<'region>,
    next: cell::Cell<fair::Axis<3>>,
}

impl<'region> Lanes<'region> {
    pub(super) fn new(slots: Slots<'region>) -> Self {
        Self {
            credits: Credits::new(slots),
            next: cell::Cell::new(DATA),
        }
    }

    pub(super) fn bind(&self, lane: LaneIndex, target: ready::Target<'region>) {
        let wake = self.credits.waiters.state(lane);
        wake.target.set(Some(target));
        wake.waiting.set(None);
    }

    pub(super) fn wake(&self, lane: LaneIndex) {
        if let Some(target) = self.credits.waiters.state(lane).target.get() {
            target.wake();
        }
    }

    pub(super) fn cancel(&self, lane: LaneIndex) {
        self.credits.waiters.state(lane).waiting.set(None);
    }

    pub(super) fn cancel_entry(&self, lane: LaneIndex, key: Index) {
        self.credits.waiters.state(lane).cancel(key);
    }

    pub(super) fn wait_local(&self, lane: LaneIndex, key: Index) {
        self.credits
            .waiters
            .state(lane)
            .waiting
            .set(Some(Wait { key, request: None }));
    }

    pub(super) fn wake_local(&self, lane: LaneIndex, key: Index) {
        let wake = self.credits.waiters.state(lane);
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

    pub(super) fn take_waiting<A>(
        &self,
        lane: LaneIndex,
        key: Index,
        source: &retain::raw::State,
        amount: A,
        acceptance: recv::Acceptance,
    ) -> Result<(), Acquire>
    where
        A: mem::raw::Amount<3, usize> + Into<payload::Requested>,
    {
        let wake = self.credits.waiters.state(lane);
        match source.try_acquire(amount) {
            Ok(()) => {
                wake.cancel(key);
                Ok(())
            }
            Err(cause) => {
                let cause = match Acquire::new(cause) {
                    Acquire::Backpressure(cause)
                        if matches!(
                            acceptance,
                            recv::Acceptance::Collected | recv::Acceptance::First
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

    /// # Safety
    /// The consuming owner carries this source and its exact outstanding amount.
    pub(super) unsafe fn release_data<A>(
        &self,
        source: &retain::raw::State,
        amount: A,
    ) where
        A: mem::raw::Amount<3, usize>,
    {
        unsafe { source.release(amount) };
        self.returned(amount);
    }

    pub(super) fn returned<A: mem::raw::Amount<3, usize>>(&self, amount: A) {
        let [data, values, bytes] = amount.get();
        if data != 0 {
            self.refund_axis(DATA);
        }
        if values != 0 {
            self.refund_axis(VALUES);
        }
        if bytes != 0 {
            self.refund_axis(BYTES);
        }
    }

    fn queue_need<A: mem::raw::Amount<3, usize>>(&self, lane: LaneIndex, amount: A) {
        let source = self.credits.state(lane);
        let [data, values, bytes] = amount.get();
        if data != 0 && !source.can_acquire(payload::Data) {
            self.credits.waiters.queue(DATA, lane);
        }
        if let Some(values) = num::NonZero::<usize>::new(values)
            && !source.can_acquire(payload::Values::new(values))
        {
            self.credits.waiters.queue(VALUES, lane);
        }
        if let Some(bytes) = num::NonZero::<usize>::new(bytes)
            && !source.can_acquire(payload::Bytes::new(bytes))
        {
            self.credits.waiters.queue(BYTES, lane);
        }
    }

    fn refund_axis(&self, part: fair::Axis<3>) {
        self.credits.waiters.chains[part.index()].refund();
    }

    pub(super) fn has_pending(&self) -> bool {
        self.credits
            .waiters
            .chains
            .iter()
            .any(pool::raw::Round::has_pending)
    }

    /// Examines at most one waiter under the arena's already-consumed permit.
    /// Refunds request a subsequent round without restarting the current one.
    pub(super) fn advance(&self) {
        for _ in 0..3 {
            let part = self.next.get();
            self.next.set(fair::Axis::ALL[(part.index() + 1) % 3]);
            let Some(lane) = self.credits.waiters.advance(part) else {
                continue;
            };
            let wake = self.credits.waiters.state(lane);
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

struct Slot<'region> {
    wake: Wake<'region>,
    credit: retain::raw::State,
}

/// The complete credit epoch borrowed by every public arena, claim, and grant.
/// Usable acquisitions exclude reuse; forgotten acquisitions stay charged until
/// their entire private accounting domain ends.
pub(in crate::reply) struct Slots<'region>(
    tail::Block<retain::raw::Pools, Slot<'region>, NonZero<u32>>,
);

impl<'region> Slots<'region> {
    pub(in crate::reply) fn try_new(layout: layout::Layout) -> Result<Self, alloc::Error> {
        let capacity = layout.admission();
        let payload = layout.payload();
        let memory = tail::Plan::try_new(layout.lane_count())?.try_allocate()?;
        let pools = retain::raw::Pools::new(capacity, payload);
        Ok(Self(memory.fill(pools, |pools, _| Slot {
            wake: Wake::new(),
            // SAFETY: fill writes the header first at its final address; both
            // states stay in this same allocation throughout every lane borrow.
            credit: unsafe { retain::raw::State::new(capacity, payload, pools) },
        })))
    }
}

pub(super) struct Credits<'region> {
    entries: cell::Cell<entries::Entries>,
    waiters: Waiters<'region>,
}

/// One successful admission and the exact lane whose entry count it increased.
/// Register consumes it immediately after admission, with no later failure point.
#[must_use = "registration must initialize its original entry"]
pub struct Registration<
    'arena,
    'region: 'arena,
    A: mem::raw::Amount<1, usize>,
> {
    pub(in crate::reply) lane: pool::Lane<'arena, 'region>,
    pub(in crate::reply) amount: A,
}

pub(super) struct Waiters<'region> {
    slots: Slots<'region>,
    chains: [pool::raw::Round<LaneIndex>; 3],
}

struct Links<'a, 'region> {
    waiters: &'a Waiters<'region>,
    part: fair::Axis<3>,
}

// SAFETY: every view binds a chain and link axis from the same Waiters; entry
// views carry a lane validated against the layout that allocated the slots.
unsafe impl pool::raw::Domain<LaneIndex> for Links<'_, '_> {
    fn chain(&self) -> &ends::Cell<pool::raw::Slot<LaneIndex>> {
        &self.waiters.chains[self.part.index()].chain
    }

    fn link(&self, index: LaneIndex) -> &pool::raw::Link<LaneIndex> {
        // SAFETY: Domain admits only layout-validated or already-stored lanes,
        // and Axis proves the exact link part.
        unsafe {
            tail::View::new(&self.waiters.slots.0)
                .as_slice()
                .get_unchecked(index.get())
                .wake
                .links
                .get_unchecked(self.part.index())
        }
    }
}

impl<'region> Waiters<'region> {
    fn state(&self, lane: LaneIndex) -> &Wake<'region> {
        &self.slot(lane).wake
    }

    /// Publishes `lane` unless it is already linked; cancellation keeps its link.
    fn queue(&self, part: fair::Axis<3>, lane: LaneIndex) {
        pool::raw::Domain::push_back(
            &Links {
                waiters: self,
                part,
            },
            lane,
        );
    }

    /// Only `advance` removes these links; it walks the exact chain it owns.
    fn advance(&self, part: fair::Axis<3>) -> Option<LaneIndex> {
        self.chains[part.index()].advance(&Links {
            waiters: self,
            part,
        })
    }

    fn slot(&self, lane: LaneIndex) -> &Slot<'region> {
        // SAFETY: LaneIndex is created only from a Lane validated against the same
        // layout that created this slot slice.
        unsafe { tail::View::new(&self.slots.0).as_slice().get_unchecked(lane.get()) }
    }
}

impl<'region> Credits<'region> {
    fn new(slots: Slots<'region>) -> Self {
        Self {
            entries: cell::Cell::new(entries::Entries::EMPTY),
            waiters: Waiters {
                slots,
                chains: [const { pool::raw::Round::new() }; 3],
            },
        }
    }

    pub(in crate::reply::retain::pool) fn can_admit<A>(&self, lane: LaneIndex, request: A) -> bool
    where
        A: mem::raw::Amount<1, usize>,
    {
        self.state(lane).can_admit(mem::raw::Amount::get(request))
    }

    pub(in crate::reply::retain::pool) fn shared_slots(&self) -> [usize; 1] {
        tail::View::new(&self.waiters.slots.0).header().shared()
    }

    pub(in crate::reply::retain::pool) fn used_entries(&self) -> Length {
        Length::new(self.entries.get().get())
    }

    pub(in crate::reply::retain::pool) fn state(
        &self,
        lane: LaneIndex,
    ) -> &retain::raw::State {
        &self.waiters.slot(lane).credit
    }

    /// # Safety
    /// The consumed Payload owns this source's one original counted admission.
    pub(in crate::reply::retain::pool) unsafe fn release_slot(
        &self,
        source: &retain::raw::State,
    ) {
        unsafe { source.release_slot() };
        self.entries.set(self.entries.get().release(entries::Unit));
    }
}

impl<'arena, 'region, A: mem::raw::Amount<1, usize>>
    Registration<'arena, 'region, A>
{
    pub(in crate::reply) fn try_new(
        lane: pool::Lane<'arena, 'region>,
        request: A,
    ) -> Result<Self, fair::Cause<usize, 2>> {
        let credits = &lane.pool().lanes().credits;
        let source = credits.state(lane.index());
        source
            .try_admit(request.get())
            .map_err(|error| match error {
                fair::Cause::Overflow {
                    held, requested, ..
                } => fair::Cause::Overflow {
                    axis: fair::Axis::<2>::ALL[0],
                    held,
                    requested,
                },
                fair::Cause::Exhausted {
                    required,
                    available,
                    ..
                } => fair::Cause::Exhausted {
                    axis: fair::Axis::<2>::ALL[0],
                    required,
                    available,
                },
            })?;
        credits.entries.set(credits.entries.get().admit(request));
        Ok(Self {
            lane,
            amount: request,
        })
    }
}

impl<'arena, 'region> Registration<'arena, 'region, entries::Unit> {
    pub(in crate::reply::retain::pool) fn into_lane(self) -> pool::Lane<'arena, 'region> {
        self.lane
    }
}

const _: [(); size_of::<Registration<'static, 'static, entries::Unit>>()] = [(); 2 * size_of::<usize>()];
const _: [(); needs_drop::< Registration<'static, 'static, entries::Unit>, >() as usize] = [(); 0];
