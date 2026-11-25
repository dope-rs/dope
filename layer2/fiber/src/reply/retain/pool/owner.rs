use o3::{
    depot::arena::linked::{fifo::ends, slots},
    mem::{self, rc},
};

use crate::reply::{
    Length,
    arena::state::Index,
    recv,
    retain::{
        grant::{entries, payload},
        pool::{self, Acquire, Key, LeaseEdge},
    },
    usage,
};

pub(in crate::reply) struct Owner {
    pub(in crate::reply) data: ends::Exclusive<slots::Index>,
    pub(in crate::reply) acceptance: Option<recv::Accepted>,
    pub(in crate::reply) sum: payload::raw::Sum,
}

pub(in crate::reply) struct Payload<'a, 'arena, 'region> {
    sum: &'a mut payload::raw::Sum,
    key: Key<'arena, 'region>,
}

pub(in crate::reply) struct Removal<'a, 'arena, 'region, A: mem::raw::Amount<3, usize>> {
    owner: Payload<'a, 'arena, 'region>,
    amount: A,
}

impl Owner {
    pub(in crate::reply) fn new(
        admitted: pool::Registration<'_, '_, entries::Unit>,
        index: Index,
        acceptance: recv::Accepted,
    ) -> Self {
        let lane = admitted.into_lane();
        lane.pool().bind(index, lane.index());
        Self {
            data: ends::Exclusive::empty(),
            acceptance: Some(acceptance),
            sum: payload::raw::Sum::new(),
        }
    }

    pub(in crate::reply) fn len(&self) -> Length {
        Length::new(self.sum.len())
    }

    pub(in crate::reply) fn usage(&self) -> usage::Usage {
        self.sum.usage()
    }
}

impl<'a, 'arena, 'region> Payload<'a, 'arena, 'region> {
    pub(in crate::reply) fn new(
        sum: &'a mut payload::raw::Sum,
        key: Key<'arena, 'region>,
    ) -> Self {
        Self { sum, key }
    }
}

impl<'a, 'arena, 'region> Payload<'a, 'arena, 'region> {
    pub(in crate::reply) fn try_acquire<
        A: mem::raw::Amount<3, usize> + Into<payload::Requested>,
    >(
        &mut self,
        amount: A,
        acceptance: recv::Acceptance,
    ) -> Result<(), Acquire> {
        let core = self.key.parts().core;
        let lanes = &core.lanes;
        let limit = core.limit;
        let key = self.key.state().index();
        let [items, values, bytes] = amount.get();
        let current = self.sum.usage();
        let next = current
            .try_add(usage::Usage::new(
                usage::Bytes::new(bytes),
                usage::Values::new(values),
            ))
            .map_err(|cause| {
                lanes.cancel_entry(self.key.state().lane(), key);
                Acquire::Capacity(cause)
            })?;
        let held = self.sum.len();
        let mut blocked = None;
        let mut exceeded = |resource, current, added, limit| {
            if acceptance != recv::Acceptance::Payload || added > limit {
                lanes.cancel_entry(self.key.state().lane(), key);
                return Err(Acquire::Capacity(usage::Capacity::Limit {
                    resource,
                    current: usage::Current::new(current),
                    added: usage::Added::new(added),
                    limit: usage::Limit::new(limit),
                }));
            }
            blocked.get_or_insert_with(|| {
                usage::Backpressure::new(
                    resource,
                    usage::Required::new(added),
                    usage::Available::new(limit - current),
                )
            });
            Ok(())
        };
        if items > limit.data().get() - held {
            exceeded(usage::Resource::Items, held, items, limit.data().get())?;
        }
        if next.bytes() > limit.bytes() {
            exceeded(
                usage::Resource::Bytes,
                current.bytes().get(),
                bytes,
                limit.bytes().get(),
            )?;
        }
        if next.values() > limit.values() {
            exceeded(
                usage::Resource::Values,
                current.values().get(),
                values,
                limit.values().get(),
            )?;
        }
        if let Some(cause) = blocked {
            lanes.wait_local(self.key.state().lane(), key);
            return Err(Acquire::Backpressure(cause));
        }
        lanes.take_waiting(self.key.state().lane(), key, self.key.source(), amount, acceptance)?;
        // SAFETY: the original source admitted this member. Both usage totals
        // were checked above and items fit the remaining data limit.
        unsafe { self.sum.commit(held.wrapping_add(items), next) };
        Ok(())
    }

    /// # Safety
    /// The caller owns this original member's still-accounted amount.
    /// That amount must not have been removed from this sum before.
    pub(in crate::reply) unsafe fn remove<A>(
        self,
        amount: A,
    ) -> Removal<'a, 'arena, 'region, A>
    where
        A: mem::raw::Amount<3, usize>,
    {
        Removal {
            owner: self,
            amount,
        }
    }
}

impl<A: mem::raw::Amount<3, usize>> Removal<'_, '_, '_, A> {
    pub(in crate::reply) fn release(self) {
        // SAFETY: Removal retains the original unremoved member and its sum.
        let amount = unsafe { self.owner.sum.take(self.amount) };
        self.owner.key.release_data(amount);
    }

    pub(in crate::reply) fn retire(self) {
        // SAFETY: terminal/retiring owners destroyed the payload and retain its
        // original accounted amount; the exact entry's local waiter is removed.
        let amount = unsafe { self.owner.sum.take(self.amount) };
        self.owner.key.return_data(amount);
    }
}

impl<'arena, 'region, A: usage::ValueAmount>
    Removal<'_, 'arena, 'region, payload::Value<A>>
{
    #[inline]
    pub(in crate::reply) fn try_node(
        self,
    ) -> Result<mem::Lease<LeaseEdge<'arena, 'region, payload::Failure<A>>>, rc::Error>
    {
        let Self { owner, amount } = self;
        let (data, retained) = amount.split();
        let lease = owner.key.try_lease(retained)?;
        // SAFETY: the lease was admitted without removing this original member.
        unsafe { owner.sum.take(amount) };
        owner.key.release_data(data);
        Ok(lease)
    }
}
