//! Typed views over one reply slot.

use o3::{
    depot,
    mem::{self, rc},
};
use std::mem::size_of;

use crate::reply::{
    arena::{backing::Backing, state, state::order},
    order::Depth,
    retain::{self, grant::payload, pool},
    usage::{self, Footprint, amount::Amount as _},
};

mod end;
pub use end::End;

pub(in crate::reply) type Item<C, A> = (C, payload::Value<A>);

pub struct Failed<C> {
    pub(in crate::reply) value: C,
    pub(in crate::reply) amount: payload::Failure,
}

pub(crate) struct State<E, const KINDS: usize = 1> {
    pub(in crate::reply) end: End<E>,
    pub(in crate::reply) owner: pool::Owner<KINDS>,
}

pub struct Slot<'a, 's, 'd, D, A: usage::amount::Amount, E = D, const KINDS: usize = 1> {
    pub(in crate::reply) state: &'a mut State<E, KINDS>,
    pub(in crate::reply) backing: &'s Backing<'d, D, A>,
    pub(in crate::reply) index: state::Index,
}

pub struct Failure<'a, 's, 'd, E, K = (), const KINDS: usize = 1> {
    order: order::Slot<'a, 's, 'd, K>,
    owner: &'a mut pool::Owner<KINDS>,
    end: &'a mut End<E>,
    signal: &'a mut state::Signal<'d>,
}

impl<'a, 's, 'd, E, K, const KINDS: usize> Failure<'a, 's, 'd, E, K, KINDS> {
    pub(in crate::reply) const fn new(
        order: order::Slot<'a, 's, 'd, K>,
        owner: &'a mut pool::Owner<KINDS>,
        end: &'a mut End<E>,
        signal: &'a mut state::Signal<'d>,
    ) -> Self {
        Self {
            order,
            owner,
            end,
            signal,
        }
    }

    pub(in crate::reply) fn fail_pop<'cause, C>(self, cause: &'cause C) -> Depth
    where
        E: From<&'cause C>,
    {
        unsafe { self.end.fail_zero(cause) };
        self.order.finish(self.signal)
    }

    /// # Safety
    /// Publish only the value with this exact usage into this same Open end.
    /// Transfer the lease's unchanged amount once, then settle the tag before notify.
    pub unsafe fn try_reserve(
        self,
        usage: usage::Usage,
    ) -> Result<
        (
            mem::Lease<order::Refund<'a, 's, 'd, payload::Failure, KINDS>, mem::lease::Open>,
            order::Slot<'a, 's, 'd, K>,
            &'a mut End<E>,
            &'a mut state::Signal<'d>,
        ),
        usage::Acquire,
    > {
        let Self {
            order,
            owner,
            end,
            signal,
        } = self;
        let amount = payload::Failure::new(usage);
        let accepted = owner.acceptance;
        let lease = order::Refund::try_new(owner, order.key, amount, accepted)?;
        Ok((lease, order, end, signal))
    }
}

impl<E: Footprint, K, const KINDS: usize> Failure<'_, '_, '_, E, K, KINDS> {
    pub fn try_fail(self, value: E) -> Result<Depth, (E, usage::Acquire)> {
        let usage = value.footprint().usage();
        let (lease, order, end, signal) = match unsafe { self.try_reserve(usage) } {
            Ok(admitted) => admitted,
            Err(cause) => return Err((value, cause)),
        };
        unsafe { end.fail(value, *lease.item()) };
        let _ = lease.into_parts();
        Ok(order.finish(signal))
    }
}

impl<'s, 'd, D, A: usage::amount::Amount, E, const KINDS: usize> Slot<'_, 's, 'd, D, A, E, KINDS> {
    pub(in crate::reply) fn release_failed(&mut self, Failed { value, amount }: Failed<E>) -> E {
        let key = unsafe { self.backing.resources.key(self.index) };
        unsafe { pool::Payload::new(&mut self.state.owner.sum, key).remove(amount) }.release();
        value
    }
}

impl<'s, 'd, D, A: usage::ValueAmount, E, const KINDS: usize> Slot<'_, 's, 'd, D, A, E, KINDS> {
    pub fn try_node(&mut self) -> Result<Option<retain::Node<'s, 'd, D, A>>, rc::Error> {
        let owner = &mut self.state.owner;
        let Some((index, front)) = (unsafe { self.backing.items.fifo_front(&owner.data) }) else {
            return Ok(None);
        };
        let key = unsafe { self.backing.resources.key(self.index) };
        let claim =
            unsafe { pool::Payload::new(&mut owner.sum, key).remove(front.1) }.try_node()?;
        let value = depot::raw::Arena::fifo_detach(unsafe {
            depot::raw::Proof::new(((&self.backing.items, &mut owner.data), index))
        });
        Ok(Some(retain::Node {
            value,
            _claim: claim,
            _region: std::marker::PhantomData,
        }))
    }
}

impl<E, const KINDS: usize> State<E, KINDS> {
    pub(in crate::reply) fn drain_one<D, A: usage::amount::Amount>(
        &mut self,
        items: &depot::raw::Arena<Item<D, A>, (), false>,
        key: pool::Key<'_, '_>,
    ) -> bool {
        if let Some((index, front)) = unsafe { items.fifo_front(&self.owner.data) } {
            let amount = front.1;
            let node = depot::raw::Arena::fifo_detach(unsafe {
                depot::raw::Proof::new(((items, &mut self.owner.data), index))
            });
            let pending = !self.owner.data.is_empty()
                || matches!(self.end, End::Failed(_) | End::DrainingFailed(_));
            drop(node);
            unsafe { pool::Payload::new(&mut self.owner.sum, key).remove(amount) }.retire();
            return pending;
        }
        if let Some(Failed { value, amount }) = self.end.take_failure() {
            drop(value);
            unsafe { pool::Payload::new(&mut self.owner.sum, key).remove(amount) }.retire();
        }
        false
    }
}

const _: [(); size_of::<Item<(), usage::Usage>>()] = [(); size_of::<usage::Usage>()];
const _: [(); size_of::<Failed<u64>>()] = [(); size_of::<(u64, usage::Usage)>()];
