use std::{mem::MaybeUninit, ptr::NonNull};

use dope_core::driver::{route::Identity, schedule::clock};
use o3::{
    alloc,
    depot::{capacity, heap},
};

use crate::network::{
    conn::{pool, slot::types::Control},
    wire,
};

type Priority<'d, K> = (clock::Deadline<'d>, K);
type Resident<L> = MaybeUninit<L>;
type Heap<'d, ID, K, L> = alloc::raw::Block<
    heap::raw::Capacity<
        (pool::Key<'d, ID>, Priority<'d, K>),
        u32,
        Resident<L>,
        capacity::Count,
        true,
    >,
    u32,
    NonNull<Resident<L>>,
>;

pub(crate) struct Timers<'d, ID: Identity, K: Copy + Ord, L: Copy> {
    heap: Heap<'d, ID, K, L>,
}

pub(crate) enum TimerEntry<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy> {
    Vacant(TimerSlot<'a, 'd, ID, K, L, false>),
    Occupied(TimerSlot<'a, 'd, ID, K, L, true>, Priority<'d, K>),
}

pub(crate) struct TimerSlot<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy, const LIVE: bool> {
    table: &'a mut Timers<'d, ID, K, L>,
    key: pool::Key<'d, ID>,
    position: u32,
}

impl<'d, ID: Identity, K: Copy + Ord, L: Copy> Timers<'d, ID, K, L> {
    pub(crate) fn try_new(cap: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self {
            heap: heap::raw::Capacity::try_new(cap)?.repeat(MaybeUninit::uninit())?,
        })
    }
}

impl<ID: Identity, K: Copy + Ord, L: Copy> TimerEntry<'_, '_, ID, K, L> {
    pub(crate) fn lane(&mut self) -> Option<&mut L> {
        match self {
            Self::Occupied(slot, _) => Some(slot.lane()),
            Self::Vacant(_) => None,
        }
    }
}

impl<'d, ID: Identity, K: Copy + Ord, L: Copy> Timers<'d, ID, K, L> {
    /// # Safety
    /// The live connection belongs to the pool range used to allocate this table.
    pub(crate) unsafe fn entry(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec>,
    ) -> TimerEntry<'_, 'd, ID, K, L> {
        let key = source.key();
        // SAFETY: the endpoint admits this live connection and its table at the same pool capacity.
        let position = unsafe { self.heap.position(key) };
        if position != u32::MAX {
            // SAFETY: a nonempty reverse entry names an initialized heap member.
            let &(member, first) = unsafe { self.heap.heap_value(position as usize) };
            if member == key {
                return TimerEntry::Occupied(
                    TimerSlot {
                        table: self,
                        key,
                        position,
                    },
                    first,
                );
            }
        }
        TimerEntry::Vacant(TimerSlot {
            table: self,
            key,
            position,
        })
    }

    fn first(&self) -> Option<&(pool::Key<'d, ID>, Priority<'d, K>)> {
        // SAFETY: this table owns the initialized dense prefix and its reverse map together.
        unsafe { self.heap.heap_first() }
    }

    /// # Safety
    /// The occupied loan retains this exact generation and dense position.
    unsafe fn update(&mut self, key: pool::Key<'d, ID>, position: u32, first: Priority<'d, K>) {
        unsafe {
            heap::raw::Source::replace::<true>(&mut self.heap, position as usize, (key, first))
        };
    }

    pub(crate) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        let (_, (at, _)) = self.first()?;
        Some(*at)
    }

    pub(crate) fn due(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<(TimerSlot<'_, 'd, ID, K, L, true>, Priority<'d, K>)> {
        let &(key, first) = self.first()?;
        if first.0 > now {
            return None;
        }
        Some((
            TimerSlot {
                table: self,
                key,
                position: 0,
            },
            first,
        ))
    }
}

impl<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy + Default> TimerEntry<'a, 'd, ID, K, L> {
    pub(crate) fn reset(self, first: Priority<'d, K>) -> &'a mut L {
        match self {
            Self::Vacant(slot) => slot.insert(first),
            Self::Occupied(slot, old) => {
                // SAFETY: the occupied loan retains this exact generation and position.
                if first != old {
                    unsafe { slot.table.update(slot.key, slot.position, first) };
                }
                unsafe { slot.table.heap.resident_mut(slot.key) }.write(L::default())
            }
        }
    }
}

impl<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy> TimerSlot<'a, 'd, ID, K, L, false> {
    pub(crate) fn insert(self, first: Priority<'d, K>) -> &'a mut L
    where
        L: Default,
    {
        let heap = &mut self.table.heap;
        let empty = L::default();
        // SAFETY: an absent reverse entry leaves one free position. An old generation
        // keeps the same physical index. The exclusive loan prevents observation until return.
        unsafe {
            if self.position == u32::MAX {
                heap::raw::Source::append(heap, (self.key, first));
            } else {
                heap::raw::Source::replace::<false>(
                    heap,
                    self.position as usize,
                    (self.key, first),
                );
            }
            heap.resident_mut(self.key).write(empty)
        }
    }
}

impl<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy> TimerSlot<'a, 'd, ID, K, L, true> {
    pub(crate) fn key(&self) -> pool::Key<'d, ID> {
        self.key
    }

    pub(crate) fn lane(&mut self) -> &mut L {
        // SAFETY: full-key admission retains the initialized resident under this table loan.
        unsafe { self.table.heap.resident_mut(self.key).assume_init_mut() }
    }

    pub(crate) fn replace(self, first: Priority<'d, K>) {
        // SAFETY: this exclusive slot retains the same generation, dense position and resident.
        unsafe { self.table.update(self.key, self.position, first) };
    }

    pub(crate) fn remove(self) {
        // SAFETY: removal consumes the initialized member. Its Copy resident has no destructor.
        unsafe { heap::raw::Source::remove(&mut self.table.heap, self.position as usize) };
    }
}
