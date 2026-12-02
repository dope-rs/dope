//! Mutable protocol order transitions.

use std::{array, mem::size_of, num::NonZero};

use o3::{
    alloc, depot,
    depot::{
        arena::{linked::fifo::ends, slab},
        capacity,
        index::Initialized,
        queue::links,
    },
};

use crate::reply::{
    LaneIndex,
    arena::state::{self, Retired},
    layout, order,
    retain::pool,
};

mod lease;
pub use lease::Refund;

type End = Option<state::EntryKey>;

pub(in crate::reply) struct Lane {
    pub(in crate::reply) ends: ends::Cell<End>,
    pub(in crate::reply) depth: order::Depth,
    hooks: [links::Hook; 2],
}

pub struct Queues {
    lanes: alloc::array::raw::Block<Lane, capacity::Count>,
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

    pub fn cancel_entry(&self) {
        self.key.cancel_entry(self.key.state().lane());
    }

    pub(in crate::reply) fn finish(self, signal: &mut state::Signal<'d>) -> order::Depth {
        self.cancel_entry();
        let (depth, tag) = self.take();
        drop(tag);
        signal.notify();
        depth
    }

    pub fn take(self) -> (order::Depth, Option<K>) {
        self.front.pop(self.member)
    }

    /// # Safety
    /// The selected end is Drained; this pop is its only ordered retirement.
    pub unsafe fn retire(self) -> (order::Depth, Option<K>, Option<Retired>) {
        let index = self.front.key().index();
        let (depth, tag) = self.front.pop(self.member);
        let retired = self.key.is_vacant().then(|| Retired::new(index));
        (depth, tag, retired)
    }
}

pub(in crate::reply) struct Member<K> {
    pub(in crate::reply) tag: Option<K>,
    pub(in crate::reply) next: Option<state::EntryKey>,
}

pub(in crate::reply) struct Front<'a> {
    ends: &'a ends::Cell<Option<state::EntryKey>>,
    key: state::EntryKey,
    depth: &'a mut order::Depth,
}

impl Lane {
    pub(in crate::reply) fn front(&mut self) -> Option<Front<'_>> {
        Some(Front {
            key: self.ends.head()?,
            ends: &self.ends,
            depth: &mut self.depth,
        })
    }
}

impl Front<'_> {
    pub(in crate::reply) const fn key(&self) -> state::EntryKey {
        self.key
    }

    pub(in crate::reply) fn pop<K>(self, member: &mut Member<K>) -> (order::Depth, Option<K>) {
        unsafe { depot::raw::EndsPop::advance(self.ends, member.next) };
        self.depth.0 = capacity::Count::new(self.depth.0.raw() - 1);
        (*self.depth, member.tag.take())
    }
}

impl Queues {
    pub(in crate::reply) fn clear<'d, E, K, const KINDS: usize>(
        &mut self,
        slots: &slab::Store<state::Entry<'d, E, K, KINDS>, state::EntryTag>,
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

fn lane(index: links::Index) -> LaneIndex {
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
        let lanes = alloc::array::raw::Block::try_new(count, ())?.init(|index| {
            let index = NonZero::<u32>::MIN.saturating_add(index as u32).into();
            Lane {
                ends: ends::Cell::empty(),
                depth: order::Depth::ZERO,
                hooks: array::from_fn(|_| links::Hook::new(index)),
            }
        });
        Ok(Self {
            lanes,
            heads: array::from_fn(|_| links::Cycle::new()),
        })
    }

    pub(in crate::reply) fn view(&self, index: LaneIndex) -> &Lane {
        // SAFETY: the arena admits lanes against this immutable layout.
        unsafe { self.lanes.get_unchecked(index.get()) }
    }

    pub(in crate::reply) fn route(&mut self, index: LaneIndex) -> &mut Lane {
        // SAFETY: the arena admits lanes against this immutable layout.
        unsafe { self.lanes.get_unchecked_mut(index.get()) }
    }

    pub(in crate::reply) fn deactivate(&mut self, lane: LaneIndex) {
        let member = lane.into();
        self.remove::<0>(member);
        self.remove::<1>(member);
    }

    pub(in crate::reply) fn contains(&self, lane: LaneIndex) -> bool {
        self.link::<0>(lane.into()).is_linked(lane.get())
    }

    pub(in crate::reply) fn reserve(&mut self, lane: LaneIndex) {
        self.insert::<1>(lane.into());
    }

    pub(in crate::reply) fn next<const N: usize>(&mut self) -> Option<LaneIndex> {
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

    pub(in crate::reply) fn insert<const N: usize>(&self, member: links::Index) -> bool {
        if self.link::<N>(member).is_linked(member.get()) {
            return false;
        }
        // SAFETY: this exact hook is vacant and its family's ring is reciprocal.
        unsafe { depot::raw::Hooks::cycle_push(&Hooks::<N>(&self.lanes), &self.heads[N], member) };
        true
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

const _: [(); size_of::<Front<'static>>()] = [(); 3 * size_of::<usize>()];
