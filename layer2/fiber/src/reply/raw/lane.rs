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
    /// The cutoff was observed in this original arena; its generation may have retired.
    pub unsafe fn contains(
        self,
        cutoff: order::Cutoff,
        _token: &region::Token<region::Identity<'d>>,
    ) -> bool {
        let Some(end) = cutoff.key() else {
            return false;
        };
        let Ok(entry) = self.arena.slots.try_get_ptr(end.raw()) else {
            return false;
        };
        (unsafe { (*entry).member.tag.is_some() })
            && unsafe { self.arena.backing.resources.key(end.index()) }
                .state()
                .lane()
                == self.index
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
            if reply::raw::Push::new(self, token).fail(cause).is_none() {
                return Progress::Complete(order::Depth::ZERO);
            }
            drop(lease.commit());
        }
    }

    pub fn activate(self, token: &mut region::Token<region::Identity<'d>>) {
        let order = token.borrow_mut(&self.arena.order);
        if order.insert::<0>(self.index).is_break() {
            return;
        }
        let credit = pool::Lane::new(self);
        if credit.has_reserve() {
            let _ = order.insert::<1>(self.index);
        }
    }

    pub fn deactivate(self, token: &mut region::Token<region::Identity<'d>>) {
        pool::Lane::new(self).cancel();
        token.borrow_mut(&self.arena.order).deactivate(self.index);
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

    pub fn admission<'loan>(
        self,
        token: &'loan mut region::Token<region::Identity<'d>>,
    ) -> Result<
        groups::raw::Admitted<Self, &'loan mut region::Token<region::Identity<'d>>>,
        slab::Vacancy,
    > {
        if self.arena.slots.is_full() {
            return Err(if self.arena.is_exhausted() {
                slab::Vacancy::IdentityExhausted
            } else {
                slab::Vacancy::Full
            });
        }
        if !pool::Lane::new(self).can_admit() {
            return Err(slab::Vacancy::Full);
        }
        Ok(groups::raw::Admitted { lane: self, token })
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
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> Result<groups::raw::Reserved<'a, 's, 'd, D, A, E, K, ONE, KINDS, N>, attach::Error> {
        self.group::<N>()?.reserve(token)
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
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> Result<groups::raw::Reserved<'a, 's, 'd, D, A, E, K, ONE, KINDS, N>, attach::Error> {
        let lane = self.0;
        let slots = &lane.arena.slots;
        let full = || attach::Error::Full {
            len: slots.len(),
            capacity: layout::Entries::new(slots.capacity()),
        };
        let terminal = if N == 0 {
            unsafe { slab::raw::Vacant::try_reserve(slots) }.map_err(|cause| match cause {
                slab::Vacancy::IdentityExhausted => attach::Error::IdentityExhausted,
                slab::Vacancy::Full => full(),
            })?
        } else {
            let needed = entries::Group::<N>::VALUE.get();
            let usable = slots.remaining().get();
            if needed > usable {
                return Err(attach::Error::IdentityExhausted);
            }
            if needed > usable - lane.arena.inflight().get() {
                return Err(full());
            }
            // SAFETY: usable excludes retired positions, inflight covers live and reserved slots,
            // and the exclusive token preserves the admitted N+1 vacancies.
            unsafe { slab::raw::Vacant::claim(slots) }
        };
        let accounts = &lane.arena.backing.resources.lanes().credits;
        accounts
            .state(lane.index)
            .entries::<true, N>(entries::Group::VALUE)
            .map_err(|cause| attach::Error::entries(lane.index, cause))?;
        // SAFETY: the charged group and every required vacancy belong to this exclusive lane loan.
        Ok(unsafe { groups::raw::Reserved::charged(lane, token, terminal) })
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
        let order = token.borrow_mut(&self.arena.order);
        let capacity = pool::Lane::new(self);
        if !capacity.has_reserve() {
            order.remove::<1>(self.index);
        }
        let lane = order.route(self.index);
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
