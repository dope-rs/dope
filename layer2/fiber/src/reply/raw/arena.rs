use crate::reply::{
    self, Length, Registered, Work, order,
    retain::{
        self,
        grant::amounts,
        pool::{self, owner},
    },
    usage::{self, amount},
};
use dope::core::driver::schedule::{app, ready::wake::Waker};
use o3::{
    base::cell::region,
    depot::{
        self,
        arena::slab,
        capacity,
        index::{Initialized, Unborrowed},
    },
    mem::rc,
};
use std::{
    cell, marker,
    mem::{MaybeUninit, needs_drop},
    num::NonZero,
    ops::ControlFlow,
    ptr, task,
};

pub struct Arena<
    'd,
    D,
    A: amount::Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
> {
    pub(in crate::reply) slots:
        slab::Store<reply::raw::Entry<'d, E, K, KINDS>, reply::raw::EntryTag>,
    pub(in crate::reply) order: region::Value<region::Identity<'d>, order::raw::Queues>,
    pub(in crate::reply) backing: reply::raw::Backing<'d, D, A>,
    pub(super) lanes: NonZero<u32>,
    pub(super) next: cell::Cell<reply::raw::Retirement>,
}

pub(super) struct Slot<'a, 's, 'd, D, A: amount::Amount, E, K, const KINDS: usize> {
    pub(super) entry: slab::raw::Retirement<'a, reply::raw::Entry<'d, E, K, KINDS>>,
    pub(super) backing: &'s reply::raw::Backing<'d, D, A>,
    pub(super) index: reply::raw::Index,
}

impl<'s, 'd, D, A: amount::Amount, E, K, const KINDS: usize> Slot<'_, 's, 'd, D, A, E, K, KINDS> {
    pub(super) fn end(
        &mut self,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Result<ControlFlow<()>, E>> {
        let entry = self.entry.get_mut();
        let end = ptr::from_mut(&mut entry.state.end);
        let failure = match unsafe { &mut *end } {
            reply::raw::End::Complete => return task::Poll::Ready(Ok(ControlFlow::Continue(()))),
            reply::raw::End::Acknowledged => return task::Poll::Ready(Ok(ControlFlow::Break(()))),
            reply::raw::End::Failed(failure) => unsafe {
                reply::raw::End::take_failed(end, failure)
            },
            _ => {
                if let Some(wake) = wake {
                    entry.signal.register(wake);
                }
                return task::Poll::Pending;
            }
        };
        task::Poll::Ready(Err(failure.refund(
            &mut entry.state.owner,
            &self.backing.resources,
            self.index,
        )))
    }
    pub(super) fn front<const ONE: bool>(
        &mut self,
    ) -> Option<reply::raw::Front<'_, 's, 'd, D, A, ONE>> {
        reply::raw::Front::new(
            &mut self.entry.get_mut().state.owner,
            self.backing,
            self.index,
        )
    }
}

impl<'s, 'd, D, A: usage::ValueAmount, E, K, const KINDS: usize>
    Slot<'_, 's, 'd, D, A, E, K, KINDS>
{
    pub(super) fn try_first<const WAKE: bool>(
        &mut self,
    ) -> Result<Option<retain::raw::Node<'s, 'd, D, A>>, rc::Error> {
        let output = cell::Cell::new(MaybeUninit::uninit());
        // SAFETY: continuation proves try_node initialized this exact output.
        Ok(self
            .try_node::<WAKE, _>(&output)?
            .continue_value()
            .map(|()| unsafe { output.into_inner().assume_init() }))
    }

    pub(super) fn try_node<const WAKE: bool, V: From<retain::raw::Node<'s, 'd, D, A>>>(
        &mut self,
        output: &cell::Cell<MaybeUninit<V>>,
    ) -> Result<ControlFlow<()>, rc::Error> {
        let owner = &mut self.entry.get_mut().state.owner;
        let Some(front) = (unsafe { self.backing.items.fifo_front(&mut owner.data) }) else {
            return Ok(ControlFlow::Break(()));
        };
        let key = unsafe { self.backing.resources.key(self.index) };
        let claim = unsafe { owner.sum.try_node::<WAKE, _>(key, front.get().1) }?;
        output.set(MaybeUninit::new(V::from(retain::raw::Node {
            value: front.detach(),
            _claim: claim,
            _region: marker::PhantomData,
        })));
        Ok(ControlFlow::Continue(()))
    }
}

pub(crate) struct State<E, const KINDS: usize = 1> {
    pub(in crate::reply) end: reply::raw::End<E>,
    pub(in crate::reply) owner: owner::Owner<KINDS>,
}

impl<E, const KINDS: usize> State<E, KINDS> {
    pub(in crate::reply) fn drain<'d, const ONE: bool, const RETIRE: bool, D, A: amount::Amount>(
        &mut self,
        backing: &reply::raw::Backing<'d, D, A>,
        key: pool::Key<'_, 'd>,
    ) -> Option<Work> {
        let end = ptr::from_mut(&mut self.end);
        let failure = match unsafe { &mut *end } {
            reply::raw::End::Drained if RETIRE => return None,
            open @ reply::raw::End::Open if RETIRE => {
                *open = reply::raw::End::Complete;
                key.cancel_entry();
                None
            }
            reply::raw::End::Failed(failure) => Some(failure),
            ack @ reply::raw::End::Acknowledged => {
                *ack = reply::raw::End::Complete;
                // SAFETY: this unlinked entry owns the charge and has no reply item.
                unsafe {
                    self.owner
                        .sum
                        .refund::<false, _>(key, amounts::Value::new(self.owner.sum.usage()))
                };
                return Some(Work::Idle);
            }
            _ => None,
        };
        if let Some(front) = unsafe { backing.items.fifo_front(&mut self.owner.data) } {
            // SAFETY: the retiring slot owns this live FIFO and this exact resource key.
            unsafe { self.owner.sum.discard(key, front) };
            if (!ONE && !self.owner.data.is_empty()) || failure.is_some() {
                return Some(Work::Pending);
            }
        } else if let Some(failure) = failure {
            let reply::raw::Failed { value, amount } =
                unsafe { reply::raw::End::take_failed(end, failure) };
            drop(value);
            unsafe { self.owner.sum.refund::<false, _>(key, amount) };
        }
        Some(Work::Idle)
    }
}

impl<'d, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Arena<'d, D, A, E, K, ONE, KINDS>
{
    pub const fn capacity(&self) -> NonZero<u32> {
        self.lanes
    }

    pub fn lane<'s>(
        physical: depot::raw::Proof<(&'s Self, reply::raw::LaneIndex), capacity::Physical>,
    ) -> reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS> {
        let (arena, index) = physical.into_inner();
        reply::raw::Lane { arena, index }
    }

    pub fn try_lane(
        &self,
        index: reply::raw::LaneIndex,
    ) -> Result<reply::raw::Lane<'_, 'd, D, A, E, K, ONE, KINDS>, reply::raw::Error> {
        let index = reply::raw::LaneIndex::try_within(index, self.lanes)?;
        Ok(reply::raw::Lane { arena: self, index })
    }

    pub fn work(&self) -> Work {
        if self.backing.resources.has_work() {
            Work::Pending
        } else {
            Work::Idle
        }
    }

    fn advance(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<reply::raw::Released> {
        self.backing.resources.lanes().advance();
        for _ in 0..2 {
            match self.next.get() {
                reply::raw::Retirement::Released => {
                    self.next.set(reply::raw::Retirement::Entry);
                    if let Some(released) = self.backing.resources.pop_released() {
                        let (index, key) = released.into_inner();
                        // SAFETY: the released entry is live and the token excludes slab loans.
                        let mut entry = unsafe { self.retirement(index) };
                        return entry
                            .get_mut()
                            .member
                            .tag
                            .is_none()
                            .then(|| unsafe { self.discard::<false>(key.state().lane(), entry) });
                    }
                }
                reply::raw::Retirement::Entry => {
                    self.next.set(reply::raw::Retirement::Released);
                    if let Some(retired) = self.backing.resources.pop_retired() {
                        return self.retire(token, retired);
                    }
                }
            }
        }
        None
    }

    pub fn maintain(
        &self,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<reply::raw::Released> {
        if matches!(self.work(), Work::Idle) {
            return None;
        }
        let _permit = work.permit()?;
        self.advance(token)
    }

    pub fn pick_active(
        &self,
        _token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<reply::raw::Lane<'_, 'd, D, A, E, K, ONE, KINDS>> {
        let credits = &self.backing.resources.lanes().credits;
        let index = if credits.shared_slots()[0] != 0 {
            credits.next::<0>(None)
        } else {
            credits.next::<1>(None)
        }?;
        Some(reply::raw::Lane { arena: self, index })
    }

    pub fn inflight(&self) -> Length {
        self.backing.resources.lanes().credits.used_entries()
    }

    pub fn is_exhausted(&self) -> bool {
        self.slots.remaining().get() == 0
    }

    pub(in crate::reply) fn entry<P>(
        bound: &Registered<'_, Self, P>,
    ) -> *mut reply::raw::Entry<'d, E, K, KINDS> {
        // SAFETY: this registered entry index belongs to this arena's initialized slots.
        unsafe {
            depot::raw::Proof::<_, Initialized<P>>::new((
                &bound.source().slots,
                (*bound.key()).into(),
            ))
        }
        .into()
    }

    pub(super) fn slot<'a, 's: 'a, const N: usize>(
        _token: &'a mut region::Token<region::Identity<'d>>,
        owner: &reply::raw::Receiver<&'s Self, N>,
    ) -> Slot<'a, 's, 'd, D, A, E, K, KINDS> {
        // SAFETY: the receiver owns this initialized slot and the token excludes other slot access.
        Slot {
            entry: unsafe { owner.arena.retirement(owner.slots.0) },
            backing: &owner.arena.backing,
            index: owner.slots.0,
        }
    }

    /// # Safety
    /// The unlinked entry owns this lane's entry charge. ACK returns its sole payload charge too.
    pub(super) unsafe fn discard<const ACK: bool>(
        &self,
        lane: reply::raw::LaneIndex,
        mut entry: slab::raw::Retirement<'_, reply::raw::Entry<'d, E, K, KINDS>>,
    ) -> reply::raw::Released {
        let usage = if ACK {
            entry.get_mut().state.owner.sum.usage()
        } else {
            usage::Usage::ZERO
        };
        unsafe {
            self.backing
                .resources
                .lanes()
                .credits
                .refund::<_, 0, ACK, true>(lane, amounts::Value::new(usage))
        };
        entry.discard();
        reply::raw::Released::new(lane)
    }

    /// # Safety
    /// The index is live and exclusively loaned in this arena.
    unsafe fn retirement(
        &self,
        index: reply::raw::Index,
    ) -> slab::raw::Retirement<'_, reply::raw::Entry<'d, E, K, KINDS>> {
        slab::raw::Retirement::from_live(unsafe {
            depot::raw::Proof::<_, Unborrowed<Self>>::new((&self.slots, index.into()))
        })
    }

    pub(in crate::reply) fn retire(
        &self,
        _token: &mut region::Token<region::Identity<'d>>,
        retired: depot::raw::Proof<
            (reply::raw::Index, pool::Key<'_, 'd>),
            Initialized<reply::raw::Retired>,
        >,
    ) -> Option<reply::raw::Released> {
        let (index, key) = retired.into_inner();
        // SAFETY: the retiring entry is live and the token excludes slab loans.
        let mut slot = unsafe { self.retirement(index) };
        let entry = slot.get_mut();
        match entry.state.drain::<ONE, true, _, _>(&self.backing, key) {
            Some(Work::Pending) => {
                self.backing
                    .resources
                    .defer(reply::raw::Retired::new(index));
                return None;
            }
            Some(Work::Idle) => {
                entry.state.end = reply::raw::End::Drained;
                if key.state().retire().is_break() || entry.member.tag.is_some() {
                    return None;
                }
            }
            None => {}
        }
        Some(unsafe { self.discard::<false>(key.state().lane(), slot) })
    }

    pub fn pop_tag(
        physical: depot::raw::Proof<(&mut Self, reply::raw::LaneIndex), capacity::Physical>,
    ) -> Option<Option<K>> {
        let (arena, lane) = physical.into_inner();
        let front = arena.order.get_mut().route(lane).front()?;
        let entry = unsafe {
            depot::raw::Proof::<_, Initialized<Self>>::new((
                &arena.slots,
                front.key().index().into(),
            ))
        }
        .into();
        Some(unsafe { front.pop(&mut (*entry).member, order::raw::After::Done) }.take_tag())
    }
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize> Drop
    for Arena<'_, D, A, E, K, ONE, KINDS>
{
    fn drop(&mut self) {
        if needs_drop::<K>() {
            self.order.get_mut().clear(&self.slots);
        }
        for entry in self.slots.entries() {
            let slab::Entry::Occupied(mut occupied) = entry else {
                continue;
            };
            if !matches!(occupied.get().state.end, reply::raw::End::Drained) {
                let index = unsafe { depot::raw::Compact::from_raw(occupied.key().index()) };
                let key = unsafe { self.backing.resources.key(index) };
                let state = &mut occupied.get_mut().state;
                while state.drain::<ONE, false, _, _>(&self.backing, key) == Some(Work::Pending) {}
            }
            occupied.discard();
        }
    }
}
