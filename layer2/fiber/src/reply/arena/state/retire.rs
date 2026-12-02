//! Incremental reply-entry retirement.

use o3::{
    base::cell::region,
    depot::{
        self,
        arena::slab,
        capacity,
        index::{Initialized, Unborrowed},
    },
};

use crate::reply::{self, LaneIndex, arena::state, retain::pool, slot::End, usage};

/// Sole authority to advance retirement of this occupied reply entry.
#[repr(transparent)]
pub struct Retired(state::Index);

impl Retired {
    pub(in crate::reply) const fn new(index: state::Index) -> Self {
        Self(index)
    }

    pub(in crate::reply) const fn index(&self) -> state::Index {
        self.0
    }
}

impl<'d, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    reply::Arena<'d, D, A, E, K, ONE, KINDS>
{
    fn discard<P>(
        retired: depot::raw::Proof<(&Self, state::Index), Unborrowed<P>>,
        order: &mut state::order::Queues,
    ) -> LaneIndex {
        let (arena, index) = retired.into_inner();
        let key = unsafe { arena.backing.resources.key(index) };
        let lane = key.state().lane();
        let reserved = key.source().is_reserved();
        unsafe { key.release_slot() };
        // SAFETY: the consumed retired proof retains this same unborrowed slot.
        slab::Store::discard(unsafe {
            depot::raw::Proof::<_, Unborrowed<P>>::new((&arena.slots, index.into()))
        });
        if reserved && order.contains(lane) {
            order.reserve(lane);
        }
        lane
    }

    pub(in crate::reply::arena) fn retire(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        retired: Retired,
    ) -> Option<LaneIndex> {
        let index = retired.index();
        let order = token.borrow_mut(&self.order);
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<Retired>>::new((&self.slots, index.into()))
        };
        let entry = slab::Store::value_ptr(live);
        let key = unsafe { self.backing.resources.key(index) };
        let state = unsafe { &mut (*entry).state };
        if !matches!(state.end, End::Drained) {
            if !matches!(state.end, End::Draining | End::DrainingFailed(_)) {
                let end = std::ptr::from_mut(&mut state.end);
                match unsafe { &mut *end } {
                    End::Failed(failure) => {
                        let failure = unsafe { std::ptr::read(failure) };
                        unsafe { std::ptr::write(end, End::DrainingFailed(failure)) };
                    }
                    _ => state.end = End::Draining,
                }
                key.cancel_entry(key.state().lane());
            }
            if state.drain_one(&self.backing.items, key) {
                self.backing.resources.defer(retired);
                return None;
            }
            state.end = End::Drained;
            key.retire();
            if unsafe { (*entry).member.tag.is_some() } || !key.is_vacant() {
                return None;
            }
        }
        Some(Self::discard(
            unsafe { depot::raw::Proof::<_, Unborrowed<Retired>>::new((self, index)) },
            order,
        ))
    }

    pub(in crate::reply::arena) fn retained(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        released: pool::Released<'_>,
    ) -> Option<LaneIndex> {
        let index = released.index();
        let order = token.borrow_mut(&self.order);
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<pool::Released<'_>>>::new((
                &self.slots,
                index.into(),
            ))
        };
        let entry = slab::Store::value_ptr(live);
        if unsafe { (*entry).member.tag.is_some() } {
            return None;
        }
        Some(Self::discard(
            unsafe { depot::raw::Proof::<_, Unborrowed<pool::Released<'_>>>::new((self, index)) },
            order,
        ))
    }
}

impl<'d, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    reply::Arena<'d, D, A, E, K, ONE, KINDS>
{
    pub fn pop_tag(
        physical: depot::raw::Proof<(&mut Self, LaneIndex), capacity::Physical>,
    ) -> Option<Option<K>> {
        let (arena, lane) = physical.into_inner();
        let front = arena.order.get_mut().route(lane).front()?;
        let entry = slab::Store::value_ptr(unsafe {
            depot::raw::Proof::<_, Initialized<Self>>::new((
                &arena.slots,
                front.key().index().into(),
            ))
        });
        Some(front.pop(unsafe { &mut (*entry).member }).1)
    }
}

impl<D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize> Drop
    for reply::Arena<'_, D, A, E, K, ONE, KINDS>
{
    fn drop(&mut self) {
        if std::mem::needs_drop::<K>() {
            self.order.get_mut().clear(&self.slots);
        }
        for entry in self.slots.entries() {
            let slab::Entry::Occupied(mut occupied) = entry else {
                continue;
            };
            let index = unsafe { depot::raw::Compact::from_raw(occupied.key().index()) };
            let key = unsafe { self.backing.resources.key(index) };
            let state = &mut occupied.get_mut().state;
            if !matches!(state.end, End::Drained) {
                key.cancel_entry(key.state().lane());
                while state.drain_one(&self.backing.items, key) {}
                key.retire();
            }
            unsafe { key.release_slot() };
            occupied.discard();
        }
    }
}
