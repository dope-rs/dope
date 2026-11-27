//! Typed views over one reply slot.

use o3::{
    depot::{self, arena::linked::slots},
    mem::{self, rc},
};
use std::mem::size_of;

use crate::reply::{
    arena::{backing::Backing, state, state::order},
    order::Depth,
    recv,
    retain::{self, grant::payload, pool},
    usage::{self, Footprint, amount::Amount as _},
};

mod end;
pub use end::End;

pub(in crate::reply) type Item<C> = (C, payload::Value<<C as Footprint>::Amount>);

pub struct Failed<C> {
    pub(in crate::reply) value: C,
    pub(in crate::reply) amount: payload::Failure,
}

pub(crate) struct State<E> {
    pub(in crate::reply) end: End<E>,
    pub(in crate::reply) owner: pool::Owner,
}

pub struct Slot<'a, 's, 'd, D: Footprint, E = D> {
    pub(in crate::reply) state: &'a mut State<E>,
    pub(in crate::reply) backing: &'s Backing<'d, D>,
    pub(in crate::reply) index: state::Index,
}

pub struct Failure<'a, 's, 'd, E, K = ()> {
    order: order::Slot<'a, 's, 'd, K>,
    owner: &'a mut pool::Owner,
    end: &'a mut End<E>,
    signal: &'a mut state::Signal<'d>,
}

impl<'a, 's, 'd, E, K> Failure<'a, 's, 'd, E, K> {
    pub(in crate::reply) const fn new(
        order: order::Slot<'a, 's, 'd, K>,
        owner: &'a mut pool::Owner,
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
            mem::Lease<order::Refund<'a, 's, 'd, payload::Failure>, mem::lease::Open>,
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
        let acceptance = owner
            .acceptance
            .map(recv::Accepted::acceptance)
            .unwrap_or(recv::Acceptance::Collected);
        let lease = order::Refund::try_new(owner, order.key, amount, acceptance)?;
        Ok((lease, order, end, signal))
    }
}

impl<E: Footprint, K> Failure<'_, '_, '_, E, K> {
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

impl<'s, 'd, D: Footprint, E> Slot<'_, 's, 'd, D, E> {
    pub(in crate::reply) fn release_failed(&mut self, Failed { value, amount }: Failed<E>) -> E {
        let key = unsafe { self.backing.resources.key(self.index) };
        unsafe { pool::Payload::new(&mut self.state.owner.sum, key).remove(amount) }.release();
        value
    }
}

impl<'s, 'd, D: Footprint<Amount: usage::ValueAmount>, E> Slot<'_, 's, 'd, D, E> {
    pub fn try_node(&mut self) -> Result<Option<retain::Node<'s, 'd, D>>, rc::Error> {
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
        }))
    }
}

impl<E> State<E> {
    pub(in crate::reply) fn drain_one<D: Footprint>(
        &mut self,
        items: &depot::raw::Arena<Item<D>, (), false>,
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

#[must_use]
pub(in crate::reply) struct Push<'a, 's, 'd, C: Footprint, S = Option<&'a mut state::Signal<'d>>> {
    entry: slots::Vacant<Item<C>, slots::Borrow<'s, Item<C>, false>>,
    lease: mem::Lease<order::Refund<'a, 's, 'd, payload::Value<C::Amount>>, mem::lease::Open>,
    signal: S,
}

impl<'a, 's, 'd, C: Footprint, S> Push<'a, 's, 'd, C, S> {
    pub(in crate::reply) fn reserve(
        items: &'s depot::raw::Arena<Item<C>, (), false>,
        owner: &'a mut pool::Owner,
        key: pool::Key<'s, 'd>,
        amount: C::Amount,
        policy: recv::Acceptance,
        signal: S,
    ) -> Result<Self, pool::Acquire> {
        let lease = order::Refund::try_new(owner, key, payload::Value::new(amount), policy)?;
        let entry = unsafe { items.reserve() };
        Ok(Self {
            entry,
            lease,
            signal,
        })
    }

    pub(in crate::reply) fn insert(self, value: C) -> S {
        let (refund, amount) = self.lease.into_parts();
        let claim = self.entry.insert((value, amount));
        slots::Live::append_ends(unsafe {
            depot::raw::Proof::new((claim, &mut refund.owner.data))
        });
        self.signal
    }
}

impl<C: Footprint> Push<'_, '_, '_, C> {
    pub(in crate::reply) fn commit(mut self, value: C) {
        let (refund, _) = self.lease.parts_mut();
        if matches!(refund.owner.acceptance, Some(recv::Accepted::First)) {
            refund.owner.acceptance = None;
        }
        if let Some(signal) = self.insert(value) {
            signal.notify();
        }
    }
}

const _: [(); size_of::<Item<()>>()] = [(); size_of::<usage::Usage>()];
const _: [(); size_of::<Failed<u64>>()] = [(); size_of::<(u64, usage::Usage)>()];
