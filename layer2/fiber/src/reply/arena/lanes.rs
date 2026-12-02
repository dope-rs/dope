use std::{mem, num::NonZero};

use dope::{
    core::driver::{
        route::Identity,
        schedule::{app, ready},
    },
    manifold::client::conn,
};
use o3::{
    base::{cell::region, num::bounded},
    depot::{self, arena::slab, index::Initialized, queue::links},
};

use crate::reply::{
    self, Arena, Progress, Work,
    arena::state::{self, Push},
    order,
    retain::{self, pool},
    usage,
};

/// Identity of one lane within a reply arena layout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct LaneIndex(bounded::raw::U32<0, { u32::MAX - 2 }>);

impl LaneIndex {
    /// Creates a lane identity for a later arena-capacity check.
    pub const fn new<const INDEX: u32>() -> Self {
        Self(bounded::raw::U32::exact::<INDEX>())
    }

    pub const ZERO: Self = Self(bounded::raw::U32::exact::<0>());

    pub fn from_conn<ID: Identity>(lane: conn::Lane<'_, ID>) -> Self {
        let index = lane.slot().position().get() - 1;
        // SAFETY: connection slot indices are bounded by the 24-bit route domain.
        unsafe { depot::raw::Compact::from_raw(index) }
    }

    pub(in crate::reply) const fn try_within(
        index: Self,
        lanes: NonZero<u32>,
    ) -> Result<Self, Error> {
        if index.get() >= lanes.get() as usize {
            return Err(Error::Lane {
                index,
                capacity: lanes,
            });
        }
        Ok(index)
    }

    pub const fn get(self) -> usize {
        self.0.into_usize()
    }
}

impl From<LaneIndex> for links::Index {
    fn from(index: LaneIndex) -> Self {
        Self::from(index.0)
    }
}

impl From<bounded::raw::U32<0, { u32::MAX - 2 }>> for LaneIndex {
    fn from(index: bounded::raw::U32<0, { u32::MAX - 2 }>) -> Self {
        Self(index)
    }
}

const _: [(); mem::size_of::<LaneIndex>()] = [(); mem::size_of::<u32>()];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Lane {
        index: LaneIndex,
        capacity: NonZero<u32>,
    },
}

const _: [(); mem::size_of::<Error>()] = [(); 2 * mem::size_of::<u32>()];

pub struct Lane<
    's,
    'd,
    D,
    A: usage::amount::Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
> {
    pub(in crate::reply) arena: &'s Arena<'d, D, A, E, K, ONE, KINDS>,
    pub(in crate::reply) index: LaneIndex,
}

impl<D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize> Copy
    for Lane<'_, '_, D, A, E, K, ONE, KINDS>
{
}

impl<D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize> Clone
    for Lane<'_, '_, D, A, E, K, ONE, KINDS>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'s, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Lane<'s, 'd, D, A, E, K, ONE, KINDS>
{
    pub const fn index(self) -> LaneIndex {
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
    pub unsafe fn contains_cutoff(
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

    pub fn select<'a>(
        self,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
    where
        's: 'a,
    {
        Push::new(self, token)
    }

    pub fn try_reserve(
        self,
        usage: usage::Usage,
    ) -> Result<retain::Reservation<'s, 'd>, usage::Capacity> {
        pool::Lane::new(self).try_reserve(usage)
    }

    pub fn complete(self, token: &mut region::Token<region::Identity<'d>>) -> order::Depth {
        self.select(token).complete()
    }

    pub fn fail_one<C>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        cause: C,
    ) -> order::Depth
    where
        E: for<'cause> From<&'cause C>,
    {
        match self.select(token).try_failure() {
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
            if self.select(token).fail(cause).is_none() {
                return Progress::Complete(order::Depth::ZERO);
            }
            drop(lease.commit());
        }
    }

    pub fn activate(self, token: &mut region::Token<region::Identity<'d>>) {
        let order = token.borrow_mut(&self.arena.order);
        if !order.insert::<0>(self.index.into()) {
            return;
        }
        let credit = pool::Lane::new(self);
        if credit.has_reserve() {
            order.reserve(self.index);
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
        let entry = slab::Store::value_ptr(unsafe {
            depot::raw::Proof::<_, Initialized<state::order::Queues>>::new((
                &self.arena.slots,
                key.index().into(),
            ))
        });
        unsafe { (*entry).member.tag.as_ref() }
    }

    pub fn registration<'loan>(
        self,
        token: &'loan mut region::Token<region::Identity<'d>>,
    ) -> Result<
        reply::Registration<Self, &'loan mut region::Token<region::Identity<'d>>>,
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
        Ok(reply::Registration { lane: self, token })
    }
}

#[must_use = "released lane evidence must be consumed"]
#[repr(transparent)]
pub struct Released(NonZero<usize>);

impl Released {
    pub(in crate::reply::arena) const fn new(index: LaneIndex) -> Self {
        Self(NonZero::<usize>::MIN.saturating_add(index.get()))
    }

    pub fn index(self) -> LaneIndex {
        unsafe { depot::raw::Compact::from_raw((self.0.get() - 1) as u32) }
    }
}

const _: [(); mem::size_of::<Released>()] = [(); mem::size_of::<usize>()];
const _: [(); mem::align_of::<Released>()] = [(); mem::align_of::<usize>()];
const _: [(); mem::size_of::<Option<Released>>()] = [(); mem::size_of::<usize>()];
