use std::{mem::MaybeUninit, num::NonZero, ops::ControlFlow};

use o3::{
    base::cell::region,
    depot::{
        self, arena::{linked::fifo::ends, slab}, array::init, capacity, index::Initialized,
    },
    mem::raw::Amount,
};

use crate::reply::{
    self, arena::state, layout, recv, recv::attach,
    retain::{grant::{self, entries}, pool}, usage::Footprint,
};

impl<'s, 'd, D: Footprint, E, K> reply::Lane<'s, 'd, D, E, K> {
    pub fn register(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        accept: recv::Accepted,
        tag: K,
    ) -> Result<recv::Registration<'s, 'd, D, E, K>, attach::Error> {
        let slots = &self.arena.slots;
        let order = token.borrow_mut(&self.arena.order);
        let full = attach::Error::Full {
            len: slots.len(),
            capacity: layout::Entries::new(slots.capacity()),
        };
        let vacant = unsafe { slots.reserve() }.map_err(|cause| match cause {
            slab::Vacancy::Full => full,
            slab::Vacancy::IdentityExhausted => attach::Error::IdentityExhausted,
        })?;
        let capacity = pool::Lane::new(self);
        let plan = pool::Registration::try_new(capacity, entries::Unit)
            .map_err(|cause| attach::Error::Capacity { lane: self.index, cause })?;
        if !capacity.has_reserve() {
            order.remove::<1>(capacity.index().into());
        }
        let (key, _) = self.arena.install(vacant, plan, accept, tag);
        let mut singleton = ends::Exclusive::empty();
        ends::Exclusive::push_back(unsafe {
            depot::raw::Proof::new((&mut singleton, key, None))
        });
        self.arena.append(order, self.index, &mut singleton, entries::Unit);
        Ok(recv::Registration { lane: self, key })
    }
}

pub(super) type Vacant<'a, 'd, E, K> =
    slab::Vacant<slab::entries::Pending<'a, state::Entry<'d, E, K>>, state::EntryTag, false>;

pub(super) type GroupPlan<'s, 'd, const N: usize> =
    pool::Registration<'s, 'd, entries::Group<N>>;

impl<'s, 'd, D: Footprint, E, K> reply::Lane<'s, 'd, D, E, K> {
    pub fn reserve_group<'a, const N: usize>(
        self,
        token: &'a mut region::Token<region::Identity<'d>>,
        storage: &'a mut MaybeUninit<[Vacant<'a, 'd, E, K>; N]>,
    ) -> Result<
        (
            init::Guard<'a, Vacant<'a, 'd, E, K>, N, true, init::Full>,
            Vacant<'a, 'd, E, K>,
            GroupPlan<'s, 'd, N>,
            &'a mut state::order::Queues,
        ),
        attach::Error,
    >
    where
        's: 'a,
    {
        let request = entries::Group::<N>::VALUE;
        let slots = &self.arena.slots;
        let needed = NonZero::<usize>::MIN.saturating_add(N);
        let capacity = grant::Plan::<1>::entry_limit(slots.capacity(), self.arena.lanes);
        if needed.get() > capacity {
            return Err(attach::Error::Oversized {
                requested: needed,
                capacity: layout::Entries::new(capacity),
            });
        }
        if needed.get() > slots.remaining().get() {
            return Err(attach::Error::IdentityExhausted);
        }
        let full = attach::Error::Full {
            len: slots.len(),
            capacity: layout::Entries::new(slots.capacity()),
        };
        let order = token.borrow_mut(&self.arena.order);
        let terminal = unsafe { slots.reserve() }.map_err(|_| full)?;
        let mut commands = init::Guard::<_, N, true>::new(storage);
        let commands = loop {
            match commands.next() {
                ControlFlow::Break(full) => break full,
                ControlFlow::Continue(next) => {
                    let vacant = unsafe { slots.reserve() }.map_err(|_| full)?;
                    commands = next.insert(vacant);
                }
            }
        };
        let plan = pool::Registration::try_new(pool::Lane::new(self), request)
            .map_err(|cause| attach::Error::Capacity { lane: self.index, cause })?;
        Ok((commands, terminal, plan, order))
    }

    /// # Safety
    /// Use only the unchanged plan, slots and chain from this same lane's
    /// group admission. Install exactly its N commands and terminal once.
    pub unsafe fn install_group<'a, const N: usize>(
        self,
        vacant: Vacant<'a, 'd, E, K>,
        plan: &GroupPlan<'s, 'd, N>,
        accept: recv::Accepted,
        tag: K,
        chain: &mut ends::Exclusive<Option<state::EntryKey>>,
        previous: Option<&mut Option<state::EntryKey>>,
    ) -> (recv::Registration<'s, 'd, D, E, K>, &'a mut Option<state::EntryKey>)
    where
        's: 'a,
    {
        let unit = unsafe { plan.unit() };
        let (key, next) = self.arena.install(vacant, unit, accept, tag);
        let prior = chain.back();
        if let Some(previous) = previous {
            *previous = Some(key);
        }
        ends::Exclusive::push_back(unsafe {
            depot::raw::Proof::new((chain, key, prior))
        });
        (recv::Registration { lane: self, key }, next)
    }

    /// # Safety
    /// The original N+1 admitted slots have all been installed into this
    /// unchanged, disjoint nonempty chain, and no registration has escaped.
    pub unsafe fn append_group<const N: usize>(
        self,
        plan: GroupPlan<'s, 'd, N>,
        order: &mut state::order::Queues,
        chain: &mut ends::Exclusive<Option<state::EntryKey>>,
    ) {
        let capacity = pool::Lane::new(self);
        if !capacity.has_reserve() {
            order.remove::<1>(capacity.index().into());
        }
        self.arena.append(order, self.index, chain, plan.amount());
    }
}

impl<'s, 'd, const N: usize> pool::Registration<'s, 'd, entries::Group<N>> {
    /// # Safety
    /// The caller consumes one distinct vacancy from this unchanged
    /// admitted N-command array or its terminal, exactly N+1 times total.
    pub(in crate::reply) unsafe fn unit(&self) -> pool::Registration<'s, 'd, entries::Unit> {
        pool::Registration { lane: self.lane, amount: entries::Unit }
    }

    pub(in crate::reply) fn amount(self) -> entries::Group<N> {
        self.amount
    }
}

impl<'d, D: Footprint, E, K> reply::Arena<'d, D, E, K> {
    fn install<'a>(
        &self,
        vacant: Vacant<'a, 'd, E, K>,
        plan: pool::Registration<'_, 'd, entries::Unit>,
        accept: recv::Accepted,
        tag: K,
    ) -> (state::EntryKey, &'a mut Option<state::EntryKey>) {
        let index = unsafe { depot::raw::Compact::from_raw(vacant.index().raw()) };
        let staged = vacant.stage(state::Entry {
            state: reply::State {
                end: reply::slot::End::Open,
                owner: pool::Owner::new(plan, index, accept),
            },
            member: state::order::Member { tag: Some(tag), next: None },
            signal: state::Signal::new(),
        });
        let key = unsafe { state::EntryKey::from_raw(staged.key()) };
        (key, &mut staged.commit().into_mut().member.next)
    }

    fn append(
        &self,
        order: &mut state::order::Queues,
        index: reply::LaneIndex,
        batch: &mut ends::Exclusive<Option<state::EntryKey>>,
        amount: impl Amount<1, usize>,
    ) {
        let lane = order.route(index);
        if let Some(first) = batch.head() {
            let previous = lane.ends.back();
            if let Some(previous) = previous {
                let live = unsafe {
                    depot::raw::Proof::<_, Initialized<state::order::Queues>>::new((
                        &self.slots, previous.index().into(),
                    ))
                };
                let entry = slab::Store::value_ptr(live);
                unsafe { (*entry).member.next = Some(first) };
            }
            ends::Cell::append(unsafe {
                depot::raw::Proof::new((&lane.ends, batch, previous))
            });
        }
        lane.depth.0 = capacity::Count::new(lane.depth.0.raw() + amount.get()[0] as u32);
    }
}
