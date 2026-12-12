//! Mutable protocol order transitions.

use crate::reply::{
    self, layout, order,
    recv::Accepted,
    retain::{
        grant::amounts,
        pool::{self, Key, owner::Owner},
    },
    usage::Acquire,
};
use o3::{
    alloc::{self, array},
    depot::{
        self,
        arena::{linked::fifo::ends, slab},
        capacity,
        index::Initialized,
    },
    mem::{self, lease},
};
use std::{marker, mem::size_of, ptr};
type End = Option<reply::raw::EntryKey>;

pub(in crate::reply) struct Lane {
    pub(in crate::reply) ends: ends::Cell<End>,
    pub(in crate::reply) depth: order::Depth,
}

impl alloc::Blank for Lane {
    const BLANK: Self = Self {
        ends: ends::Cell::empty(),
        depth: order::Depth::ZERO,
    };
}

pub struct Queues {
    lanes: array::raw::Block<Lane, capacity::Count>,
}

pub struct Slot<'a, 'd, E, K> {
    front: Front<'a>,
    member: &'a mut Member<K>,
    end: &'a mut reply::raw::End<E>,
    signal: &'a mut reply::raw::Signal<'d>,
}

impl<'a, 'd, E, K> Slot<'a, 'd, E, K> {
    /// # Safety
    /// All fields belong to the selected front and its end is Open.
    pub(in crate::reply) unsafe fn new<const N: usize>(
        front: Front<'a>,
        entry: &'a mut reply::raw::Entry<'d, E, K, N>,
    ) -> (Self, &'a mut Owner<N>) {
        (
            Self {
                front,
                member: &mut entry.member,
                end: &mut entry.state.end,
                signal: &mut entry.signal,
            },
            &mut entry.state.owner,
        )
    }

    pub(in crate::reply) fn complete<const ACK: bool>(
        self,
        cutoff: Option<order::Cutoff>,
    ) -> (order::Depth, bool) {
        let clear = cutoff
            .is_some_and(|cutoff| cutoff.is_empty() || cutoff.key() == Some(self.front.key()));
        let end = if ACK {
            reply::raw::End::Acknowledged
        } else {
            reply::raw::End::Complete
        };
        (self.close(end).into(), clear)
    }

    /// # Safety
    /// The wait has been cleared and this value owns the exact transferred amount.
    pub unsafe fn fail<'s>(self, value: E, amount: amounts::Failure) -> Removed<'a, 's, 'd, K> {
        self.close(reply::raw::End::Failed(reply::raw::Failed {
            value,
            amount,
        }))
    }

    fn close<'s>(self, end: reply::raw::End<E>) -> Removed<'a, 's, 'd, K> {
        unsafe { ptr::write(self.end, end) };
        unsafe { self.front.pop(self.member, After::Wake(self.signal)) }
    }
}

#[must_use]
pub struct Removed<'a, 's, 'd, K> {
    depth: order::Depth,
    tag: Option<K>,
    after: After<'a, 's, 'd>,
}
pub(in crate::reply) enum After<'a, 's, 'd> {
    Wake(&'a mut reply::raw::Signal<'d>),
    Retire(reply::raw::Index, pool::Lane<'s, 'd>),
    Done,
}
impl<K> Removed<'_, '_, '_, K> {
    pub fn take_tag(&mut self) -> Option<K> {
        self.tag.take()
    }
}
impl<K> From<Removed<'_, '_, '_, K>> for order::Depth {
    fn from(removed: Removed<'_, '_, '_, K>) -> Self {
        removed.depth
    }
}
impl<K> Drop for Removed<'_, '_, '_, K> {
    fn drop(&mut self) {
        drop(self.tag.take());
        match &mut self.after {
            After::Wake(signal) => signal.notify(),
            After::Retire(index, lane) => lane.defer(reply::raw::Retired::new(*index)),
            After::Done => {}
        }
    }
}

pub(in crate::reply) struct Member<K> {
    pub(in crate::reply) tag: Option<K>,
    pub(in crate::reply) next: Option<reply::raw::EntryKey>,
}

pub(in crate::reply) struct Front<'a> {
    lane: &'a mut Lane,
    key: reply::raw::EntryKey,
}

impl Lane {
    pub(in crate::reply) fn front(&mut self) -> Option<Front<'_>> {
        Some(Front {
            key: self.ends.head()?,
            lane: self,
        })
    }
}

impl<'a> Front<'a> {
    pub(in crate::reply) const fn key(&self) -> reply::raw::EntryKey {
        self.key
    }

    /// # Safety
    /// The member is the entry selected by this front.
    pub(in crate::reply) unsafe fn pop<'s, 'd, K>(
        self,
        member: &mut Member<K>,
        after: After<'a, 's, 'd>,
    ) -> Removed<'a, 's, 'd, K> {
        unsafe { depot::raw::EndsPop::advance(&self.lane.ends, member.next) };
        self.lane.depth.0 = capacity::Count::new(self.lane.depth.0.raw() - 1);
        Removed {
            depth: self.lane.depth,
            tag: member.tag.take(),
            after,
        }
    }
}

impl Queues {
    pub(in crate::reply) fn clear<'d, E, K, const KINDS: usize>(
        &mut self,
        slots: &slab::Store<reply::raw::Entry<'d, E, K, KINDS>, reply::raw::EntryTag>,
    ) {
        for lane in self.lanes.iter_mut() {
            while let Some(front) = lane.front() {
                let entry = unsafe {
                    depot::raw::Proof::<_, Initialized<Self>>::new((
                        slots,
                        front.key().index().into(),
                    ))
                }
                .into();
                drop(unsafe { front.pop(&mut (*entry).member, After::Done) });
            }
        }
    }
}

impl Queues {
    pub(in crate::reply) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
        let count = capacity::Count::new(layout.lane_count().get());
        let lanes = array::raw::Fill::new(array::raw::Block::try_new(count, ())?).blank();
        Ok(Self { lanes })
    }

    pub(in crate::reply) fn view(&self, index: reply::raw::LaneIndex) -> &Lane {
        // SAFETY: the arena admits lanes against this immutable layout.
        unsafe { self.lanes.get_unchecked(index.get()) }
    }

    pub(in crate::reply) fn route(&mut self, index: reply::raw::LaneIndex) -> &mut Lane {
        // SAFETY: the arena admits lanes against this immutable layout.
        unsafe { self.lanes.get_unchecked_mut(index.get()) }
    }
}

const _: [(); size_of::<Front<'_>>()] = [(); 2 * size_of::<usize>()];

pub struct Refund<'a, 's, 'd, A, const KINDS: usize = 1> {
    pub(in crate::reply) owner: &'a mut Owner<KINDS>,
    key: Key<'s, 'd>,
    amount: marker::PhantomData<A>,
}

impl<'a, 's, 'd, A, const KINDS: usize> Refund<'a, 's, 'd, A, KINDS> {
    pub(in crate::reply) fn try_new(
        owner: &'a mut Owner<KINDS>,
        key: Key<'s, 'd>,
        amount: A,
        accepted: [Option<Accepted>; KINDS],
    ) -> Result<mem::Lease<Self, lease::Open>, Acquire>
    where
        A: mem::raw::Amount<3, usize>,
    {
        owner.sum.try_acquire(key, amount, accepted)?;
        Ok(mem::Lease::open(
            Self {
                owner,
                key,
                amount: marker::PhantomData,
            },
            amount,
        ))
    }
}

impl<A: mem::raw::Amount<3, usize>, const KINDS: usize> mem::Return
    for Refund<'_, '_, '_, A, KINDS>
{
    type Item = A;

    fn return_item(self, amount: A) {
        unsafe { self.owner.sum.refund::<true, _>(self.key, amount) };
    }
}
