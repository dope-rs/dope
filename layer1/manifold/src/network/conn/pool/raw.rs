use crate::network::conn::setup::Native;
use std::{
    marker,
    mem::{self, MaybeUninit},
    num::NonZero,
    ptr::NonNull,
};

use dope_core::{
    driver::{
        route::{self, Identity, KeyTag, indices, table},
        schedule::clock,
    },
    io::socket,
};
use o3::{
    alloc::{self, array},
    base::{marker::ThreadBound, num::Epoch},
    depot::{
        self, capacity,
        heap::{self, keyed},
        index::Stored,
        map::{Entry, keyed::exact},
    },
};

use crate::network::{
    conn::{pool, slot::types::Control},
    wire,
};

type Priority<'d, K> = (clock::Deadline<'d>, K);
type Resident<L> = NonNull<MaybeUninit<L>>;

pub(crate) struct Timers<'d, ID: Identity, K, L>(
    keyed::raw::Table<pool::Key<'d, ID>, Priority<'d, K>, MaybeUninit<L>, Resident<L>>,
);
pub(crate) struct TimerSlot<'a, 'd, ID: Identity, K, L, I = u32>(
    keyed::raw::Row<'a, pool::Key<'d, ID>, Priority<'d, K>, MaybeUninit<L>, Resident<L>, I>,
);
pub(crate) enum TimerEntry<'a, 'd, ID: Identity, K, L> {
    Occupied(TimerSlot<'a, 'd, ID, K, L>),
    Vacant(TimerSlot<'a, 'd, ID, K, L, ()>),
}

impl<'d, ID: Identity, K: Copy + Ord, L: Copy> Timers<'d, ID, K, L> {
    pub(crate) fn try_new(cap: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self(keyed::raw::Table::repeat(cap, MaybeUninit::uninit())?))
    }

    /// # Safety
    /// The control belongs to the allocating pool and its predecessor's timers are retired.
    pub(crate) unsafe fn entry(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
    ) -> TimerEntry<'_, 'd, ID, K, L> {
        // SAFETY: the caller supplies the allocating pool and the exact live key.
        match unsafe {
            keyed::raw::Table::entry(depot::raw::Proof::new((&mut self.0, source.key())))
        } {
            Entry::Occupied(row) => TimerEntry::Occupied(TimerSlot(row)),
            Entry::Vacant(row) => TimerEntry::Vacant(TimerSlot(row)),
        }
    }

    pub(crate) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        self.0.first().map(|(_key, (at, _kind))| at)
    }

    pub(crate) fn due(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<(TimerSlot<'_, 'd, ID, K, L>, Priority<'d, K>)> {
        let head = self.0.first_mut().filter(|head| head.priority.0 <= now)?;
        Some((TimerSlot(head.row), head.priority))
    }
}

impl<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy> TimerEntry<'a, 'd, ID, K, L> {
    pub(crate) fn lane(&mut self) -> Option<&mut L> {
        match self {
            Self::Occupied(slot) => Some(slot.lane()),
            Self::Vacant(_) => None,
        }
    }

    pub(crate) fn reset(self, head: Priority<'d, K>) -> &'a mut L
    where
        L: Default,
    {
        match self {
            Self::Occupied(slot) => slot.0.reset(head).write(L::default()),
            Self::Vacant(slot) => slot.insert(head),
        }
    }
}

impl<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy + Default> TimerSlot<'a, 'd, ID, K, L, ()> {
    pub(crate) fn insert(self, first: Priority<'d, K>) -> &'a mut L {
        self.0.insert(first).into_inner().write(L::default())
    }
}

impl<'d, ID: Identity, K: Copy + Ord, L: Copy> TimerSlot<'_, 'd, ID, K, L> {
    pub(crate) fn key(&self) -> pool::Key<'d, ID> {
        self.0.key()
    }

    pub(crate) fn value(&self) -> Priority<'d, K> {
        self.0.value()
    }

    pub(crate) fn lane(&mut self) -> &mut L {
        // SAFETY: insertion initializes the resident before exposing the occupied row.
        unsafe { self.0.resident().assume_init_mut() }
    }

    pub(crate) fn replace(self, value: Priority<'d, K>) {
        self.0.replace(value);
    }

    pub(crate) fn remove(self) {
        self.0.remove();
    }

    pub(crate) fn commit(self, next: Option<Priority<'d, K>>) {
        self.0.commit(next);
    }
}

// SAFETY: every compact route slot round-trips with both owner brands intact;
// scalar conversions are deterministic and cannot panic or reenter storage.
unsafe impl<ID: Identity> depot::raw::Compact for pool::Physical<'_, ID> {
    const MAX: u32 = route::SLOT_MASK as u32;

    fn into_raw(self) -> u32 {
        self.lane.index().get()
    }

    unsafe fn from_raw(raw: u32) -> Self {
        use o3::depot::raw::Compact;
        Self {
            // SAFETY: Compact bounds `raw` by Self::MAX.
            lane: unsafe { <indices::SlotIndex as Compact>::from_raw(raw) },
            brand: marker::PhantomData,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<pool::Physical<'static, KeyTag<0>>>() == mem::size_of::<u32>());
    assert!(mem::align_of::<pool::Physical<'static, KeyTag<0>>>() == mem::align_of::<u32>());
};

// SAFETY: the driver identity stores the complete target, including its route and epoch.
unsafe impl<'d, ID: Identity> depot::raw::Key for pool::Key<'d, ID> {
    type Raw = route::raw::Identity<'d, ID>;

    const VACANT: Self::Raw = Self::Raw::VACANT;

    fn index(self) -> usize {
        self.lane().index().into_usize()
    }

    fn into_raw(self) -> Self::Raw {
        Self::Raw::from_target(self.target())
    }

    fn from_raw(stored: Stored<Self>) -> Self {
        // SAFETY: the depot stored this occupied encoding in this exact key domain.
        Self::from_target(unsafe { stored.into_raw().target() })
    }
}

impl<'d, ID: Identity> exact::Index for pool::Key<'d, ID> {
    fn index(self) -> usize {
        self.lane().index().into_usize()
    }

    fn word(self) -> NonZero<u64> {
        self.epoch().get()
    }

    fn key(stored: exact::Stored<Self>) -> Self {
        use o3::depot::raw::Compact;
        let epoch = Epoch::new(stored.get(), ThreadBound::NEW);
        // SAFETY: the table stored this key's epoch at this key's slot; a target is its parts.
        Self::from_target(unsafe {
            let slot = <indices::SlotIndex as Compact>::from_raw(stored.index() as u32);
            mem::transmute::<table::Parts<ID>, route::Target<'d, ID>>(table::Parts::new(
                slot, epoch,
            ))
        })
    }
}

pub(crate) struct AddressTable<'d, ID: Identity, A: socket::Prepared> {
    slots: array::raw::Block<MaybeUninit<A>, capacity::Count>,
    route: marker::PhantomData<route::Target<'d, ID>>,
}

impl<'d, ID: Identity, A: socket::Prepared> AddressTable<'d, ID, A> {
    pub(super) fn try_new(cap: table::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: array::raw::Block::try_new(cap.count(), ())?,
            route: marker::PhantomData,
        })
    }

    /// # Safety
    /// The outgoing connection holds this table's vacancy at this key until publication.
    pub(crate) unsafe fn write(&mut self, key: pool::Key<'d, ID>, peer: A) {
        // SAFETY: the retained vacancy supplies the unique physical address cell.
        unsafe { self.slots.get_unchecked_mut(key.index().into_usize()) }.write(peer);
    }

    pub(crate) fn prepared<'w, W: wire::Spec + 'w>(&self, control: &Control<'w, 'd, ID, W>) -> &A
    where
        'd: 'w,
        ID: 'w,
    {
        // SAFETY: Links writes the address before publishing this live connection.
        // The table loan excludes replacement while the socket operation reads its cell.
        unsafe {
            self.slots
                .get_unchecked(control.key.index().into_usize())
                .assume_init_ref()
        }
    }
}
