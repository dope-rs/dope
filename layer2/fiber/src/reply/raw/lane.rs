use crate::reply::{
    self, Progress, Work, layout, order,
    recv::{attach, groups},
    retain::{
        self,
        grant::{self, amounts, entries},
        pool,
    },
    usage::{self, amount},
};
use dope::core::driver::schedule::{app, ready};
use o3::{
    base::cell::region,
    depot::{
        self,
        arena::{linked::fifo::ends, slab},
        capacity,
        index::Initialized,
    },
};

use std::num::NonZero;

type Reservation<'a, 'd, A, const N: usize> =
    Result<groups::raw::Reserved<'a, 'd, A, N>, attach::Error>;

pub struct Lane<
    's,
    'd,
    D,
    A: amount::Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
> {
    pub(in crate::reply) arena: &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>,
    pub(in crate::reply) index: reply::raw::LaneIndex,
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize> Copy
    for Lane<'_, '_, D, A, E, K, ONE, KINDS>
{
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize> Clone
    for Lane<'_, '_, D, A, E, K, ONE, KINDS>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Lane<'s, 'd, D, A, E, K, ONE, KINDS>
{
    pub const fn index(self) -> reply::raw::LaneIndex {
        self.index
    }

    pub fn bind_retire(self, target: ready::Target<'d>) {
        pool::Lane::new(self).bind(target);
        if matches!(self.arena.work(), Work::Pending) {
            target.wake();
        }
    }

    pub fn depth(self, token: &region::Token<region::Identity<'d>>) -> order::Depth {
        token.borrow(&self.arena.order).view(self.index).depth
    }

    pub fn cutoff(self, token: &region::Token<region::Identity<'d>>) -> order::Cutoff {
        order::Cutoff::new(token.borrow(&self.arena.order).view(self.index).ends.back())
    }

    /// # Safety
    /// The cutoff came from this arena, and from this exact lane if `SAME_LANE`.
    pub unsafe fn live_cutoff<const SAME_LANE: bool>(
        self,
        cutoff: order::Cutoff,
        _token: &region::Token<region::Identity<'d>>,
    ) -> order::Cutoff {
        order::Cutoff::new(cutoff.key().filter(|end| {
            let Ok(position) = self.arena.slots.try_position(end.raw()) else {
                return false;
            };
            let entry: *mut _ = position.into();
            (unsafe { (*entry).member.tag.is_some() })
                && (SAME_LANE || {
                    let key = unsafe { self.arena.backing.resources.key(end.index()) };
                    key.state().lane() == self.index
                })
        }))
    }

    pub fn fail_one<C>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        cause: C,
    ) -> order::Depth
    where
        E: for<'cause> From<&'cause C>,
    {
        match reply::raw::Push::new(self, token).try_failure() {
            Ok(failure) => failure.fail_pop(&cause),
            Err(_) => self.depth(token),
        }
    }

    pub fn fail<C>(
        self,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: &C,
    ) -> Progress
    where
        E: for<'cause> From<&'cause C>,
    {
        loop {
            let Some(lease) = work.lease() else {
                let depth = self.depth(token);
                return if depth == order::Depth::ZERO {
                    Progress::Complete(depth)
                } else {
                    Progress::Pending(depth)
                };
            };
            if reply::raw::Push::new(self, token)
                .fail::<_, order::Depth>(cause)
                .is_none()
            {
                return Progress::Complete(order::Depth::ZERO);
            }
            drop(lease.commit());
        }
    }

    pub fn activate(self) {
        self.arena
            .backing
            .resources
            .lanes()
            .credits
            .activate(self.index);
    }

    pub fn suspend(self) {
        self.arena
            .backing
            .resources
            .lanes()
            .credits
            .deactivate(self.index);
    }

    pub fn deactivate(self, _token: &mut region::Token<region::Identity<'d>>) {
        pool::Lane::new(self).cancel();
        self.suspend();
    }

    pub fn front_tag<'a>(self, token: &'a region::Token<region::Identity<'d>>) -> Option<&'a K>
    where
        's: 'a,
    {
        let key = token
            .borrow(&self.arena.order)
            .view(self.index)
            .ends
            .head()?;
        let entry = unsafe {
            depot::raw::Proof::<_, Initialized<order::raw::Queues>>::new((
                &self.arena.slots,
                key.index().into(),
            ))
        }
        .into();
        unsafe { (*entry).member.tag.as_ref() }
    }

    pub fn admission(self) -> Result<(), slab::Vacancy> {
        self.arena.slots.try_ready()?;
        pool::Lane::new(self)
            .can_admit()
            .then_some(())
            .ok_or(slab::Vacancy::Full)
    }
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Lane<'_, '_, D, A, E, K, ONE, KINDS>
{
    /// # Safety
    /// Consume one unchanged reservation from this lane exactly once.
    pub unsafe fn release(self, usage: usage::Usage) {
        let lanes = self.arena.backing.resources.lanes();
        unsafe { retain::Reservation::release(lanes, self.index, amounts::Failure::new(usage)) };
    }
}
impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Lane<'s, 'd, D, A, E, K, ONE, KINDS>
{
    pub fn reserve<'a, const N: usize>(
        self,
        issue: &'a mut region::Token<region::Identity<'d, 1>>,
    ) -> Reservation<'a, 'd, &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N> {
        self.group::<N>()?.reserve(issue)
    }

    pub fn group<const N: usize>(self) -> Result<reply::raw::Group<Self, N>, attach::Error> {
        if N != 0 {
            let capacity =
                grant::Plan::<1>::entry_limit(self.arena.slots.capacity(), self.arena.capacity());
            if N >= capacity {
                return Err(attach::Error::Oversized {
                    requested: NonZero::<usize>::MIN.saturating_add(N),
                    capacity: layout::Entries::new(capacity),
                });
            }
        }
        Ok(reply::raw::Group(self))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize>
    reply::raw::Group<Lane<'s, 'd, D, A, E, K, ONE, KINDS>, N>
{
    pub fn reserve<'a>(
        &self,
        issue: &'a mut region::Token<region::Identity<'d, 1>>,
    ) -> Reservation<'a, 'd, &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>, N> {
        groups::raw::Reserved::try_new(self, groups::raw::Issuer::new(issue))
    }
}

impl<'d, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Lane<'_, 'd, D, A, E, K, ONE, KINDS>
{
    pub(in crate::reply) fn append<const N: usize>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        first: reply::raw::EntryKey,
        last: reply::raw::EntryKey,
        count: entries::Group<N>,
    ) {
        let lane = token.borrow_mut(&self.arena.order).route(self.index);
        let prior = lane.ends.back();
        if let Some(prior) = prior {
            let live = unsafe {
                depot::raw::Proof::<_, Initialized<order::raw::Queues>>::new((
                    &self.arena.slots,
                    prior.index().into(),
                ))
            };
            unsafe { (*live.into()).member.next = Some(first) };
        }
        ends::Cell::append(unsafe {
            depot::raw::Proof::new((&lane.ends, Some(first), Some(last), prior))
        });
        lane.depth.0 = capacity::Count::new(lane.depth.0.raw() + count.get() as u32);
    }
}
