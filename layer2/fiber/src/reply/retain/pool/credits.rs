use crate::reply::{
    self, Length, layout, recv,
    retain::{
        self,
        grant::{entries, payload},
        pool::{
            self, Lane,
            wake::{Wait, Wake},
        },
    },
    usage::{self, Acquire},
};
use dope::core::driver::schedule::ready;
use o3::{
    alloc::{self, tail},
    depot::arena::linked::fifo::ends,
    mem::{self, credit::fair},
};
use std::mem::forget;
use std::{
    cell,
    num::{self, NonZero},
};

/// One successful admission and the exact lane whose entry count it increased.
/// Register consumes it immediately after admission, with no later failure point.
#[must_use = "admission must initialize its original entry"]
pub(in crate::reply) struct Registration<'a, 'd, const N: usize> {
    lane: Lane<'a, 'd>,
}

const DATA: fair::Axis<3> = fair::Axis::<3>::ALL[0];
const VALUES: fair::Axis<3> = fair::Axis::<3>::ALL[1];
const BYTES: fair::Axis<3> = fair::Axis::<3>::ALL[2];

pub(in crate::reply) struct Lanes<'region> {
    pub(in crate::reply) credits: Accounts<'region>,
    next: cell::Cell<fair::Axis<3>>,
}

impl<'region> Lanes<'region> {
    pub(super) fn new(slots: Slots<'region>) -> Self {
        Self {
            credits: Accounts::new(slots),
            next: cell::Cell::new(DATA),
        }
    }

    pub(super) fn bind(&self, lane: reply::raw::LaneIndex, target: ready::Target<'region>) {
        let wake = self.credits.waiters.state(lane);
        wake.target.set(Some(target));
        wake.waiting.set(None);
    }

    pub(super) fn wake(&self, lane: reply::raw::LaneIndex) {
        if let Some(target) = self.credits.waiters.state(lane).target.get() {
            target.wake();
        }
    }

    pub(super) fn cancel(&self, lane: reply::raw::LaneIndex) {
        self.credits.waiters.state(lane).waiting.set(None);
    }

    pub(super) fn cancel_entry(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
        self.credits.waiters.state(lane).cancel(key);
    }

    pub(super) fn wait_local(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
        self.credits
            .waiters
            .state(lane)
            .waiting
            .set(Some(Wait { key, request: None }));
    }

    pub(super) fn wake_local(&self, lane: reply::raw::LaneIndex, key: reply::raw::Index) {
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

    pub(super) fn take_waiting<A, const KINDS: usize>(
        &self,
        lane: reply::raw::LaneIndex,
        key: reply::raw::Index,
        source: &retain::raw::State,
        amount: A,
        accepted: [Option<recv::Accepted>; KINDS],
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

    /// # Safety
    /// The consuming owner carries this source and its exact outstanding amount.
    pub(super) unsafe fn release_data<A>(&self, source: &retain::raw::State, amount: A)
    where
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

    fn queue_need<A: mem::raw::Amount<3, usize>>(&self, lane: reply::raw::LaneIndex, amount: A) {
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
    tail::raw::Block<retain::raw::Pools, Slot<'region>, NonZero<u32>>,
);

impl<'region> Slots<'region> {
    pub(in crate::reply) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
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

pub(in crate::reply) struct Accounts<'region> {
    entries: cell::Cell<entries::Entries>,
    waiters: Waiters<'region>,
}

struct Waiters<'region> {
    slots: Slots<'region>,
    chains: [pool::raw::Round<reply::raw::LaneIndex>; 3],
}

struct Links<'a, 'region> {
    waiters: &'a Waiters<'region>,
    part: fair::Axis<3>,
}

// SAFETY: every view binds a chain and link axis from the same Waiters; entry
// views carry a lane validated against the layout that allocated the slots.
unsafe impl pool::raw::Domain<reply::raw::LaneIndex> for Links<'_, '_> {
    fn chain(&self) -> &ends::Cell<pool::raw::Slot<reply::raw::LaneIndex>> {
        &self.waiters.chains[self.part.index()].chain
    }

    fn link(&self, index: reply::raw::LaneIndex) -> &pool::raw::Link<reply::raw::LaneIndex> {
        // SAFETY: Domain admits only layout-validated or already-stored lanes,
        // and Axis proves the exact link part.
        unsafe {
            tail::raw::View::new(&self.waiters.slots.0)
                .as_slice()
                .get_unchecked(index.get())
                .wake
                .links
                .get_unchecked(self.part.index())
        }
    }
}

impl<'region> Waiters<'region> {
    fn state(&self, lane: reply::raw::LaneIndex) -> &Wake<'region> {
        &self.slot(lane).wake
    }

    /// Publishes `lane` unless it is already linked; cancellation keeps its link.
    fn queue(&self, part: fair::Axis<3>, lane: reply::raw::LaneIndex) {
        pool::raw::Domain::push_back(
            &Links {
                waiters: self,
                part,
            },
            lane,
        );
    }

    /// Only `advance` removes these links; it walks the exact chain it owns.
    pub(super) fn advance(&self, part: fair::Axis<3>) -> Option<reply::raw::LaneIndex> {
        self.chains[part.index()].advance(&Links {
            waiters: self,
            part,
        })
    }

    fn slot(&self, lane: reply::raw::LaneIndex) -> &Slot<'region> {
        // SAFETY: reply::raw::LaneIndex is created only from a Lane validated against the same
        // layout that created this slot slice.
        unsafe {
            tail::raw::View::new(&self.slots.0)
                .as_slice()
                .get_unchecked(lane.get())
        }
    }
}

impl<'region> Accounts<'region> {
    pub(super) fn new(slots: Slots<'region>) -> Self {
        Self {
            entries: cell::Cell::new(entries::Entries::EMPTY),
            waiters: Waiters {
                slots,
                chains: [const { pool::raw::Round::new() }; 3],
            },
        }
    }

    pub(super) fn shared_slots(&self) -> [usize; 1] {
        tail::raw::View::new(&self.waiters.slots.0)
            .header()
            .shared()
    }

    pub(super) fn used_entries(&self) -> Length {
        Length::new(self.entries.get().get())
    }

    pub(in crate::reply) fn state(&self, lane: reply::raw::LaneIndex) -> &retain::raw::State {
        &self.waiters.slot(lane).credit
    }

    /// # Safety
    /// The consumed Payload owns this source's one original counted admission.
    pub(super) unsafe fn release_slot(&self, source: &retain::raw::State) {
        unsafe { source.give_entries(entries::Unit) };
        self.entries.set(self.entries.get().release(entries::Unit));
    }
}

impl<'a, 'd, const N: usize> Registration<'a, 'd, N> {
    pub(in crate::reply) fn try_new(
        lane: pool::Lane<'a, 'd>,
        request: entries::Group<N>,
    ) -> Result<Self, fair::Cause<usize, 2>> {
        let credits = &lane.pool().lanes().credits;
        let source = credits.state(lane.index());
        source
            .try_admit(mem::raw::Amount::get(request))
            .map_err(|error| match error {
                fair::Cause::Overflow {
                    held,
                    requested: want,
                    ..
                } => fair::Cause::Overflow {
                    axis: fair::Axis::<2>::ALL[0],
                    held,
                    requested: want,
                },
                fair::Cause::Exhausted {
                    required: need,
                    available: have,
                    ..
                } => fair::Cause::Exhausted {
                    axis: fair::Axis::<2>::ALL[0],
                    required: need,
                    available: have,
                },
            })?;
        credits.entries.set(credits.entries.get().admit(request));
        Ok(Self { lane })
    }
}

impl<const N: usize> Registration<'_, '_, N> {
    pub(in crate::reply) fn commit(self) -> entries::Group<N> {
        forget(self);
        entries::Group::VALUE
    }
}

impl<const N: usize> Drop for Registration<'_, '_, N> {
    fn drop(&mut self) {
        let credits = &self.lane.pool().lanes().credits;
        let amount = entries::Group::<N>::VALUE;
        unsafe { credits.state(self.lane.index()).give_entries(amount) };
        credits.entries.set(credits.entries.get().release(amount));
        self.lane.wake();
    }
}

impl<'a, 'd> Registration<'a, 'd, 0> {
    /// # Safety
    /// The original lane's Unit admission remains available until this consumption.
    pub(in crate::reply) unsafe fn admit(lane: pool::Lane<'a, 'd>) -> Self {
        let credits = &lane.pool().lanes().credits;
        unsafe { credits.state(lane.index()).admit() };
        let amount = entries::Group::<0>::VALUE;
        credits.entries.set(credits.entries.get().admit(amount));
        Self { lane }
    }
}
