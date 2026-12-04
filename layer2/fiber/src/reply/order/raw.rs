//! Mutable protocol order transitions.

use crate::reply::{
    self, layout, order,
    recv::Accepted,
    retain::{
        grant::payload,
        pool::{self, Key, Owner, Payload},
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
        queue::links,
    },
    mem::{self, lease},
};
use std::{array::from_fn, marker, mem::size_of, num::NonZero, ops::ControlFlow};
type End = Option<reply::raw::EntryKey>;

pub(in crate::reply) struct Lane {
    pub(in crate::reply) ends: ends::Cell<End>,
    pub(in crate::reply) depth: order::Depth,
    hooks: [links::Hook; 2],
}

pub struct Queues {
    lanes: array::raw::Block<Lane, capacity::Count>,
    heads: [links::Cycle; 2],
}

pub struct Slot<'a, 's, 'd, K> {
    front: Front<'a>,
    member: &'a mut Member<K>,
    pub(in crate::reply) key: pool::Key<'s, 'd>,
}

impl<'a, 's, 'd, K> Slot<'a, 's, 'd, K> {
    pub(in crate::reply) const fn new(
        front: Front<'a>,
        member: &'a mut Member<K>,
        key: pool::Key<'s, 'd>,
    ) -> Self {
        Self { front, member, key }
    }

    fn cancel_entry(&self) {
        self.key.cancel_entry(self.key.state().lane());
    }

    pub(in crate::reply) fn finish(self, signal: &mut reply::raw::Signal<'d>) -> order::Depth {
        self.completed(signal).into()
    }

    pub fn completed(self, signal: &'a mut reply::raw::Signal<'d>) -> Removed<'a, 's, 'd, K> {
        self.cancel_entry();
        self.remove(After::Wake(signal))
    }

    pub(in crate::reply) unsafe fn drained(
        self,
        lane: pool::Lane<'s, 'd>,
    ) -> Removed<'a, 's, 'd, K> {
        let after = if self.key.is_vacant() {
            After::Retire(self.front.key().index(), lane)
        } else {
            After::Done
        };
        self.remove(after)
    }

    pub(in crate::reply) fn detached(self) -> Removed<'a, 's, 'd, K> {
        self.remove(After::Done)
    }

    fn remove(self, after: After<'a, 's, 'd>) -> Removed<'a, 's, 'd, K> {
        let (depth, tag) = self.front.pop(self.member);
        Removed { depth, tag, after }
    }
}

#[must_use]
pub struct Removed<'a, 's, 'd, K> {
    depth: order::Depth,
    tag: Option<K>,
    after: After<'a, 's, 'd>,
}
enum After<'a, 's, 'd> {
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

impl Front<'_> {
    pub(in crate::reply) const fn key(&self) -> reply::raw::EntryKey {
        self.key
    }

    pub(in crate::reply) fn pop<K>(self, member: &mut Member<K>) -> (order::Depth, Option<K>) {
        unsafe { depot::raw::EndsPop::advance(&self.lane.ends, member.next) };
        self.lane.depth.0 = capacity::Count::new(self.lane.depth.0.raw() - 1);
        (self.lane.depth, member.tag.take())
    }
}

impl Queues {
    pub(in crate::reply) fn clear<'d, E, K, const KINDS: usize>(
        &mut self,
        slots: &slab::Store<reply::raw::Entry<'d, E, K, KINDS>, reply::raw::EntryTag>,
    ) {
        for lane in self.lanes.iter_mut() {
            while let Some(front) = lane.front() {
                let entry = slab::Store::value_ptr(unsafe {
                    depot::raw::Proof::<_, Initialized<Self>>::new((
                        slots,
                        front.key().index().into(),
                    ))
                });
                let (_, tag) = front.pop(unsafe { &mut (*entry).member });
                drop(tag);
            }
        }
    }
}

struct Hooks<'a, const N: usize>(&'a [Lane]);

fn lane(index: links::Index) -> reply::raw::LaneIndex {
    // SAFETY: every member was initialized within this layout's lane domain.
    unsafe { depot::raw::Compact::from_raw(index.raw()) }
}

// SAFETY: each indexed lane retains two stable, disjoint hook families.
unsafe impl<const N: usize> depot::raw::Hooks for Hooks<'_, N> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        const { assert!(N < 2) };
        // SAFETY: the caller retains this exact initialized lane index.
        &unsafe { self.0.get_unchecked(index.get()) }.hooks[N]
    }
}

impl Queues {
    pub(in crate::reply) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
        let count = capacity::Count::new(layout.lane_count().get());
        let lanes = array::raw::Block::try_new(count, ())?.init(|index| {
            let index = NonZero::<u32>::MIN.saturating_add(index as u32).into();
            Lane {
                ends: ends::Cell::empty(),
                depth: order::Depth::ZERO,
                hooks: from_fn(|_| links::Hook::new(index)),
            }
        });
        Ok(Self {
            lanes,
            heads: from_fn(|_| links::Cycle::new()),
        })
    }

    pub(in crate::reply) fn view(&self, index: reply::raw::LaneIndex) -> &Lane {
        // SAFETY: the arena admits lanes against this immutable layout.
        unsafe { self.lanes.get_unchecked(index.get()) }
    }

    pub(in crate::reply) fn route(&mut self, index: reply::raw::LaneIndex) -> &mut Lane {
        // SAFETY: the arena admits lanes against this immutable layout.
        unsafe { self.lanes.get_unchecked_mut(index.get()) }
    }

    pub(in crate::reply) fn deactivate(&mut self, lane: reply::raw::LaneIndex) {
        let member = lane.into();
        self.remove::<0>(member);
        self.remove::<1>(member);
    }

    pub(in crate::reply) fn contains(&self, lane: reply::raw::LaneIndex) -> bool {
        self.link::<0>(lane.into()).is_linked(lane.get())
    }

    pub(in crate::reply) fn next<const N: usize>(&mut self) -> Option<reply::raw::LaneIndex> {
        const { assert!(N < 2) };
        let head = self.heads[N].first()?;
        // SAFETY: only this exact hook family enters the reciprocal ring.
        unsafe { depot::raw::Hooks::cycle_step(&Hooks::<N>(&self.lanes), &self.heads[N], head) };
        Some(lane(head))
    }

    fn link<const N: usize>(&self, member: links::Index) -> &links::Hook {
        const { assert!(N < 2) };
        // SAFETY: every member belongs to this immutable initialized lane domain.
        &unsafe { self.lanes.get_unchecked(member.get()) }.hooks[N]
    }

    pub(in crate::reply) fn insert<const N: usize>(&self, member: links::Index) -> ControlFlow<()> {
        if self.link::<N>(member).is_linked(member.get()) {
            return ControlFlow::Break(());
        }
        // SAFETY: this exact hook is vacant and its family's ring is reciprocal.
        unsafe { depot::raw::Hooks::cycle_push(&Hooks::<N>(&self.lanes), &self.heads[N], member) };
        ControlFlow::Continue(())
    }

    pub(in crate::reply) fn remove<const N: usize>(&self, member: links::Index) {
        if self.link::<N>(member).is_linked(member.get()) {
            // SAFETY: membership belongs exclusively to this hook family's ring.
            unsafe {
                depot::raw::Hooks::cycle_unlink(&Hooks::<N>(&self.lanes), &self.heads[N], member)
            };
        }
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
        A: mem::raw::Amount<3, usize> + Into<payload::Requested>,
    {
        Payload::new(&mut owner.sum, key).try_acquire(amount, accepted)?;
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
        unsafe { Payload::new(&mut self.owner.sum, self.key).remove(amount) }.release();
    }
}
