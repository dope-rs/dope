use std::{cell, marker, mem, ptr, slice};

use crate::driver::retained::flight::{
    self, GENERATION_BITS, INDEX_BITS, Target,
    storage::{self, Flights, Prepared},
};
use crate::driver::route::indices::SlotIndex;
use o3::{alloc, base::num::Epoch, depot::arena::slab, mem::slot};

mod entry;
mod pool;

pub(in crate::driver::retained::flight) use entry::{Entry, Front};
pub(super) use entry::{Live, Vacant};
pub(super) use pool::{Allocation, Pool};
use pool::{Cell, Group};

const LEASED: u64 = 1 << 63;

pub(super) const ATTACHED: usize = 1;
const PENDING: usize = 2;
pub(super) const BOUND: usize = 4;
const FLAGS: usize = ATTACHED | PENDING | BOUND;
const RETIRED: usize = ATTACHED | BOUND;
const RESERVED: usize = ATTACHED | PENDING;

/// A leased group of reusable flight slots.
#[repr(transparent)]
pub struct Slots<'owner, T: Copy, const INDEX_BITS: u32 = 32, const GENERATION_BITS: u32 = 32> {
    group: ptr::NonNull<Group<T, INDEX_BITS, GENERATION_BITS>>,
    owner: marker::PhantomData<&'owner storage::Flights<T, INDEX_BITS, GENERATION_BITS>>,
}

impl<'owner, T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32>
    Slots<'owner, T, INDEX_BITS, GENERATION_BITS>
{
    /// Retains one issued slot, distinguishing temporary occupancy from the
    /// permanent retirement of every issued identity in this group.
    pub fn try_vacancy(
        &self,
    ) -> Result<storage::Vacant<'_, 'owner, T, INDEX_BITS, GENERATION_BITS>, slab::Vacancy> {
        // SAFETY: nothing accesses the group between selecting and taking its head.
        Ok(unsafe { self.front()? }.take())
    }
}

impl<T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32> Drop
    for Slots<'_, T, INDEX_BITS, GENERATION_BITS>
{
    fn drop(&mut self) {
        // SAFETY: the lease owns group admission until it drops.
        let group = unsafe { self.group.as_ref() };
        group.admission.set(group.admission.get() & !LEASED);
    }
}

impl<'owner, T: Copy, const I: u32, const G: u32> Slots<'owner, T, I, G> {
    /// # Safety
    /// No access to this group's free list may occur before the loan ends.
    pub(in crate::driver::retained::flight) unsafe fn front<'slot>(
        &'slot self,
    ) -> Result<Front<'slot, 'owner, T, I, G>, slab::Vacancy> {
        // SAFETY: the unmodified free head and its group live for this claim.
        let owner = unsafe { self.group.as_ref() };
        let Some(entry) = ptr::NonNull::new(owner.free.get()) else {
            return Err(if owner.admission.get() & !LEASED == 0 {
                slab::Vacancy::IdentityExhausted
            } else {
                slab::Vacancy::Full
            });
        };
        Ok(Front {
            vacancy: Vacant {
                entry,
                owner,
                slots: marker::PhantomData,
            },
        })
    }
}

/// Owns an initialized backing and its native entry's final destruction.
#[repr(C)]
pub struct Retiring<B, const COMPLETE: bool> {
    native: Entry<Target, INDEX_BITS, GENERATION_BITS, Target>,
    backing: mem::ManuallyDrop<B>,
}

impl<B, const COMPLETE: bool> Retiring<B, COMPLETE> {
    pub(in crate::driver::retained::flight) unsafe fn occupy<'a>(
        pointer: ptr::NonNull<Entry<Target, INDEX_BITS, GENERATION_BITS>>,
    ) -> slot::Occupied<'a, Self> {
        const {
            assert!(
                mem::size_of::<Self>()
                    == mem::size_of::<Cell<Target, B, INDEX_BITS, GENERATION_BITS>>()
            );
            assert!(
                mem::align_of::<Self>()
                    == mem::align_of::<Cell<Target, B, INDEX_BITS, GENERATION_BITS>>()
            );
            assert!(
                mem::offset_of!(Self, backing)
                    == mem::offset_of!(Cell<Target, B, INDEX_BITS, GENERATION_BITS>, backing)
            );
        }
        // SAFETY: the same group admitted layout and initialized backing; its
        // sole terminal or pre-submit authority transfers the original cell.
        unsafe {
            slot::raw::Vacant::new(&mut *pointer.cast::<mem::MaybeUninit<Self>>().as_ptr())
                .assume_init()
        }
    }

    pub fn take<'slot>(owner: slot::Occupied<'slot, Self>) -> slot::Occupied<'slot, B> {
        let mut vacant = owner.into_uninit();
        let pointer = ptr::NonNull::from(vacant.get_mut()).cast::<Self>();
        // SAFETY: disarming transfers this entire initialized cell. Releasing its
        // native Entry leaves the disjoint backing initialized and exclusively
        // borrowed from the same group until the returned owner ends.
        unsafe {
            let backing = (&raw mut (*pointer.as_ptr()).backing).cast::<mem::MaybeUninit<B>>();
            Live::reclaim::<COMPLETE>(pointer.cast());
            slot::raw::Vacant::new(&mut *backing).assume_init()
        }
    }

    pub fn backing(&mut self) -> &mut B {
        &mut self.backing
    }

    pub fn echo(&self) -> flight::Echo {
        flight::Echo::from_inner(self.native.echo.get())
    }

    pub fn slot(&self) -> SlotIndex {
        self.native.value.get().slot
    }

    pub fn epoch(&self) -> Epoch {
        self.native.value.get().epoch
    }
}

impl<B, const COMPLETE: bool> Drop for Retiring<B, COMPLETE> {
    fn drop(&mut self) {
        let pointer = ptr::NonNull::from(self);
        // SAFETY: destroy the backing through the same full-cell pointer that
        // the native entry can return to the free list for a later issuance.
        unsafe {
            mem::ManuallyDrop::drop(&mut (*pointer.as_ptr()).backing);
            Live::reclaim::<COMPLETE>(pointer.cast());
        }
    }
}

pub struct Drain<'a, B> {
    cells: slice::Iter<'a, cell::UnsafeCell<Cell<Target, B, INDEX_BITS, GENERATION_BITS>>>,
}

impl<'a, B> Drain<'a, B> {
    pub(in crate::driver::retained::flight) unsafe fn new(
        slots: &'a mut Slots<'_, Target, INDEX_BITS, GENERATION_BITS>,
    ) -> Self {
        // SAFETY: the typed owner holds this complete layout through quiescent destruction.
        Self {
            cells: unsafe { Group::cells::<B>(slots.group) }.iter(),
        }
    }
}

impl<'a, B> Iterator for Drain<'a, B> {
    type Item = slot::Occupied<'a, Retiring<B, false>>;

    fn next(&mut self) -> Option<Self::Item> {
        for cell in self.cells.by_ref() {
            let entry = Cell::entry(cell);
            // SAFETY: the exclusive group loan yields disjoint cells once. Only
            // an attached entry has an owned backing to transfer.
            unsafe {
                if entry.as_ref().is_attached() {
                    return Some(Retiring::occupy(entry));
                }
            }
        }
        None
    }
}

/// Sole preparation authority for one borrowed flight arena.
#[repr(transparent)]
pub struct Builder<'owner, T: Copy, const INDEX_BITS: u32 = 32, const GENERATION_BITS: u32 = 32> {
    pub(super) arena: &'owner Flights<T, INDEX_BITS, GENERATION_BITS>,
}

impl<'owner, T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32>
    Builder<'owner, T, INDEX_BITS, GENERATION_BITS>
{
    /// Keeps this builder borrowed until the batch is committed or rolled back.
    pub fn try_batch<const GROUPS: usize>(
        &mut self,
        caps: [usize; GROUPS],
    ) -> Result<Prepared<'_, 'owner, T, INDEX_BITS, GENERATION_BITS, GROUPS>, alloc::Error> {
        // SAFETY: the arena's exclusive owner borrow created this sole builder;
        // Prepared retains this mutable borrow until commit or rollback.
        unsafe { self.arena.try_batch::<GROUPS, ()>(caps) }
    }

    /// Completion borrows the arena independently of the next preparation.
    pub fn drain(&self) -> storage::Drain<'owner, T, INDEX_BITS, GENERATION_BITS> {
        self.arena.drain()
    }
}
