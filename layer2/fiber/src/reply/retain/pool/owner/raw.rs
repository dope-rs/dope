use crate::reply::recv;
use crate::reply::retain::{Claim, grant::amounts, pool::Key};
use crate::reply::usage::{self, Acquire, amount};
use crate::reply::{Item, Length};
use o3::{
    depot,
    mem::{self, rc},
};
use std::mem::size_of;

#[derive(Default)]
pub(in crate::reply) struct Sum([usize; 3]);

impl Sum {
    pub(in crate::reply) fn len(&self) -> Length {
        Length::new(self.0[0])
    }

    pub(in crate::reply) fn usage(&self) -> usage::Usage {
        usage::Usage::new(usage::Bytes::new(self.0[2]), self.0[1])
    }

    pub(in crate::reply) fn try_acquire<A: mem::raw::Amount<3, usize>, const KINDS: usize>(
        &mut self,
        resident: Key<'_, '_>,
        amount: A,
        accepted: [Option<recv::Accepted>; KINDS],
    ) -> Result<(), Acquire> {
        let core = resident.view().header();
        let lanes = &core.lanes;
        let limit = core.limit;
        let key = resident.state().index();
        let lane = resident.state().lane();
        let [items, values, bytes] = amount.get();
        let current = self.usage();
        let next = current
            .try_add(usage::Usage::new(usage::Bytes::new(bytes), values))
            .map_err(|cause| {
                lanes.cancel_entry(lane, key);
                Acquire::Capacity(cause)
            })?;
        let held = self.0[0];
        let mut blocked = None;
        let mut exceeded = |resource, current, added, limit| {
            if (KINDS != 0 && !matches!(accepted[0], Some(recv::Accepted::Payload)))
                || added > limit
            {
                lanes.cancel_entry(lane, key);
                return Err(Acquire::Capacity(usage::Capacity::Limit {
                    resource,
                    current,
                    added,
                    limit,
                }));
            }
            blocked
                .get_or_insert_with(|| usage::Backpressure::new(resource, added, limit - current));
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
                current.values(),
                values,
                limit.values(),
            )?;
        }
        if let Some(cause) = blocked {
            lanes.wait_local(lane, key);
            return Err(Acquire::Backpressure(cause));
        }
        lanes.take_waiting(lane, key, amount, accepted)?;
        self.0 = [held.wrapping_add(items), next.values(), next.bytes().get()];
        Ok(())
    }

    /// # Safety
    /// The caller consumes a still-charged member of this resident and sum.
    pub(in crate::reply) unsafe fn refund<const WAKE: bool, A: mem::raw::Amount<3, usize>>(
        &mut self,
        resident: Key<'_, '_>,
        amount: A,
    ) {
        self.take(amount);
        resident.refund::<WAKE, _>(amount);
    }

    /// # Safety
    /// The front is charged to this exact resident and sum.
    pub(in crate::reply) unsafe fn discard<D, A: amount::Amount>(
        &mut self,
        key: Key<'_, '_>,
        front: depot::raw::Front<'_, '_, Item<D, A>, false>,
    ) {
        let amount = front.get().1;
        front.discard();
        unsafe { self.refund::<false, _>(key, amount) };
    }

    /// # Safety
    /// The original member remains in this resident's FIFO until its scalar lease is admitted.
    pub(in crate::reply) unsafe fn try_node<'a, 'd, const WAKE: bool, A: usage::ValueAmount>(
        &mut self,
        resident: Key<'a, 'd>,
        amount: amounts::Value<A>,
    ) -> Result<Claim<'a, 'd, amounts::Failure<A>>, rc::Error> {
        let lease = resident.try_lease(amount.retained())?;
        // SAFETY: the published lease now carries the still-accounted payload.
        unsafe { self.detach::<WAKE, _>(resident, amount) };
        Ok(lease)
    }

    /// # Safety
    /// The retained payload was admitted and published; its data node still belongs to this sum.
    pub(in crate::reply) unsafe fn detach<const WAKE: bool, A: amount::Amount>(
        &mut self,
        resident: Key<'_, '_>,
        amount: amounts::Value<A>,
    ) {
        self.take(amount);
        resident.refund::<WAKE, _>(amounts::Data);
    }

    fn take<A: mem::raw::Amount<3, usize>>(&mut self, amount: A) {
        let part = amount.get();
        for axis in A::AXES {
            self.0[axis] = self.0[axis].wrapping_sub(part[axis]);
        }
    }
}

const _: [(); size_of::<Sum>()] = [(); 3 * size_of::<usize>()];
