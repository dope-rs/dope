use crate::reply::{
    self, Length, Registered, Work, order,
    retain::{grant::entries, pool},
    usage::amount,
};
use dope::core::driver::schedule::app;
use o3::{
    base::cell::region,
    depot::{
        self,
        arena::slab,
        capacity,
        index::{Initialized, Unborrowed},
    },
};
use std::{cell, mem::needs_drop, num::NonZero, ptr};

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
            let next = self.next.get();
            self.next.set(next.next());
            match next {
                reply::raw::Retirement::Released => {
                    if let Some(released) = self.backing.resources.pop_released() {
                        return self
                            .retained(token, released)
                            .map(reply::raw::Released::new);
                    }
                }
                reply::raw::Retirement::Entry => {
                    if let Some(retired) = self.backing.resources.pop_retired() {
                        return self.retire(token, retired).map(reply::raw::Released::new);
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
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<reply::raw::Lane<'_, 'd, D, A, E, K, ONE, KINDS>> {
        let order = token.borrow_mut(&self.order);
        let index = if self.backing.resources.lanes().credits.shared_slots()[0] != 0 {
            order.next::<0>()
        } else {
            order.next::<1>()
        }?;
        Some(reply::raw::Lane { arena: self, index })
    }

    pub fn inflight(&self) -> Length {
        self.backing.resources.lanes().credits.used_entries()
    }

    pub fn is_exhausted(&self) -> bool {
        self.slots.remaining().get() == 0
    }
}

impl<'d, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Arena<'d, D, A, E, K, ONE, KINDS>
{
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

    pub(in crate::reply) fn slot<'a, 's: 'a, P: 'a>(
        _token: &'a mut region::Token<region::Identity<'d>>,
        bound: Registered<'s, Self, P>,
    ) -> reply::raw::Slot<'a, 's, 'd, D, A, E, KINDS> {
        let entry = Self::entry(&bound);
        let (arena, index) = bound.into_inner();
        unsafe {
            reply::raw::Slot {
                signal: &mut (*entry).signal,
                state: &mut (*entry).state,
                backing: &arena.backing,
                index,
            }
        }
    }
}

impl<'d, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Arena<'d, D, A, E, K, ONE, KINDS>
{
    pub(in crate::reply) fn order_of<P>(
        _token: &region::Token<region::Identity<'d>>,
        bound: Registered<'_, Self, P>,
    ) -> order::State {
        let pointer = Self::entry(&bound);
        if unsafe { (*pointer).member.tag.is_some() } {
            order::State::Linked
        } else {
            order::State::Detached
        }
    }
}

impl<'d, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Arena<'d, D, A, E, K, ONE, KINDS>
{
    fn discard<P>(
        retired: depot::raw::Proof<(&Self, reply::raw::Index), Unborrowed<P>>,
        order: &mut order::raw::Queues,
    ) -> reply::raw::LaneIndex {
        let (arena, index) = retired.into_inner();
        let key = unsafe { arena.backing.resources.key(index) };
        let lane = key.state().lane();
        let accounts = &arena.backing.resources.lanes().credits;
        let source = accounts.state(lane);
        let reserved = source.is_reserved();
        // SAFETY: this retired entry owns exactly one outstanding charge from its lane.
        unsafe { accounts.release(source, entries::Group::<0>::VALUE) };
        // SAFETY: the consumed retired proof retains this same unborrowed slot.
        slab::raw::Retirement::discard(unsafe {
            depot::raw::Proof::<_, Unborrowed<P>>::new((&arena.slots, index.into()))
        });
        if reserved && order.contains::<0>(lane) {
            let _ = order.insert::<1>(lane);
        }
        lane
    }

    pub(in crate::reply) fn retire(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        retired: reply::raw::Retired,
    ) -> Option<reply::raw::LaneIndex> {
        let index = retired.index();
        let order = token.borrow_mut(&self.order);
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<reply::raw::Retired>>::new((
                &self.slots,
                index.into(),
            ))
        };
        let entry = live.into();
        let key = unsafe { self.backing.resources.key(index) };
        let state = unsafe { &mut (*entry).state };
        if !matches!(state.end, reply::raw::End::Drained) {
            if !matches!(
                state.end,
                reply::raw::End::Draining | reply::raw::End::DrainingFailed(_)
            ) {
                let end = ptr::from_mut(&mut state.end);
                match unsafe { &mut *end } {
                    reply::raw::End::Failed(failure) => {
                        let failure = unsafe { ptr::read(failure) };
                        unsafe { ptr::write(end, reply::raw::End::DrainingFailed(failure)) };
                    }
                    _ => state.end = reply::raw::End::Draining,
                }
                key.cancel_entry();
            }
            if state.drain(&self.backing, key) == Work::Pending {
                self.backing.resources.defer(retired);
                return None;
            }
            state.end = reply::raw::End::Drained;
            if key.state().retire().is_break() || unsafe { (*entry).member.tag.is_some() } {
                return None;
            }
        }
        Some(Self::discard(
            unsafe { depot::raw::Proof::<_, Unborrowed<reply::raw::Retired>>::new((self, index)) },
            order,
        ))
    }

    pub(in crate::reply) fn retained(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        released: pool::Released<'_>,
    ) -> Option<reply::raw::LaneIndex> {
        let index = released.index();
        let order = token.borrow_mut(&self.order);
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<pool::Released<'_>>>::new((
                &self.slots,
                index.into(),
            ))
        };
        let entry = live.into();
        if unsafe { (*entry).member.tag.is_some() } {
            return None;
        }
        Some(Self::discard(
            unsafe { depot::raw::Proof::<_, Unborrowed<pool::Released<'_>>>::new((self, index)) },
            order,
        ))
    }
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Arena<'_, D, A, E, K, ONE, KINDS>
{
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
        Some(front.pop(unsafe { &mut (*entry).member }).1)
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
                while state.drain(&self.backing, key) == Work::Pending {}
            }
            occupied.discard();
        }
    }
}
