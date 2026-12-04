use std::{cell, marker, mem, num, ptr};

use o3::{
    base::num::Epoch,
    depot::arena::slab,
    mem::{Lease, slot},
};

use crate::driver::route::indices::SlotIndex;

use crate::driver::retained::flight::{
    self, GENERATION_BITS, INDEX_BITS, Target,
    storage::{
        Echo, generation_max,
        pool::{Cell, Group, LEASED},
    },
};

const ATTACHED: usize = 1;
const PENDING: usize = 2;
const BOUND: usize = 4;
const FLAGS: usize = ATTACHED | PENDING | BOUND;
const RETIRED: usize = ATTACHED | BOUND;
#[repr(C, align(8))]
pub(in crate::driver::retained::flight) struct Entry<T: Copy, const I: u32, const G: u32> {
    value: cell::Cell<mem::MaybeUninit<T>>,
    word: cell::Cell<*mut Group<T, I, G>>,
    index: u32,
    generation: cell::Cell<num::NonZero<u32>>,
}

#[repr(C)]
pub(super) struct Vacant<'a, T: Copy, const I: u32, const G: u32> {
    entry: ptr::NonNull<Entry<T, I, G>>,
    owner: &'a Group<T, I, G>,
}

pub(in crate::driver::retained::flight) struct Front<
    'slot,
    'owner,
    T: Copy,
    const I: u32,
    const G: u32,
> {
    vacancy: Vacant<'owner, T, I, G>,
    slots: marker::PhantomData<&'slot Slots<'owner, T, I, G>>,
}

#[repr(transparent)]
pub(super) struct Live<'a, T: Copy, const I: u32, const G: u32> {
    entry: ptr::NonNull<Entry<T, I, G>>,
    invariant: marker::PhantomData<fn(&'a ()) -> &'a ()>,
}

#[repr(transparent)]
pub(super) struct Bound<'a, T: Copy, const I: u32, const G: u32> {
    live: Live<'a, T, I, G>,
}

impl<T: Copy, const I: u32, const G: u32> Entry<T, I, G> {
    pub(super) const fn new(index: u32, next: *mut Self) -> Self {
        Self {
            value: cell::Cell::new(mem::MaybeUninit::uninit()),
            word: cell::Cell::new(next.cast()),
            index,
            generation: cell::Cell::new(num::NonZero::<u32>::MIN),
        }
    }

    pub(super) fn is_free(&self) -> bool {
        self.word.get().addr() & FLAGS == 0
    }

    pub(super) fn is_retired(&self) -> bool {
        self.word.get().addr() == RETIRED
    }

    /// # Safety
    /// The unoccupied entry belongs to this group and may be issued again.
    pub(super) unsafe fn return_free(entry: ptr::NonNull<Self>, owner: &Group<T, I, G>) {
        // SAFETY: the original cell pointer remains valid and its native word is free.
        unsafe { entry.as_ref() }.word.set(owner.free.get().cast());
        owner.free.set(entry.as_ptr());
    }

    pub(super) fn is_pending(&self) -> bool {
        self.word.get().addr() & PENDING != 0
    }

    fn is_attached(&self) -> bool {
        let address = self.word.get().addr();
        address != RETIRED && address & ATTACHED != 0
    }

    pub(super) unsafe fn finish(entry: ptr::NonNull<Self>) {
        // SAFETY: the arena retains this original owned through finalization.
        let epoch = unsafe { entry.as_ref() }.generation.get();
        if let Some(bound) = unsafe { Self::bind(entry, epoch) } {
            bound.finish();
        }
    }

    pub(super) unsafe fn bind<'a>(
        entry: ptr::NonNull<Self>,
        expected: num::NonZero<u32>,
    ) -> Option<Bound<'a, T, I, G>> {
        // SAFETY: the directory retains the original cell owned for 'a.
        let value = unsafe { entry.as_ref() };
        let pointer = value.word.get();
        let address = pointer.addr();
        if address & (PENDING | BOUND) != PENDING || value.generation.get() != expected {
            return None;
        }
        value.word.set(pointer.map_addr(|address| address | BOUND));
        Some(Bound {
            live: Live {
                entry,
                invariant: marker::PhantomData,
            },
        })
    }
}

/// A leased group of reusable flight slots.
#[repr(transparent)]
pub struct Slots<'owner, T: Copy, const INDEX_BITS: u32 = 32, const GENERATION_BITS: u32 = 32> {
    pub(super) group: ptr::NonNull<Group<T, INDEX_BITS, GENERATION_BITS>>,
    pub(super) owner: marker::PhantomData<&'owner super::Flights<T, INDEX_BITS, GENERATION_BITS>>,
}

impl<'owner, T: Copy, const INDEX_BITS: u32, const GENERATION_BITS: u32>
    Slots<'owner, T, INDEX_BITS, GENERATION_BITS>
{
    /// Retains one issued slot, distinguishing temporary occupancy from the
    /// permanent retirement of every issued identity in this group.
    pub fn try_vacancy(
        &self,
    ) -> Result<super::Vacant<'_, 'owner, T, INDEX_BITS, GENERATION_BITS>, slab::Vacancy> {
        // SAFETY: nothing accesses the group between selecting and taking its head.
        let take = unsafe { self.front()? };
        Ok(take.take())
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
    pub(in crate::driver::retained::flight) fn as_ptr(&self) -> *const () {
        self.group.as_ptr().cast()
    }

    /// # Safety
    /// No access to this group's free list may occur before the loan ends.
    pub(in crate::driver::retained::flight) unsafe fn front<'slot>(
        &'slot self,
    ) -> Result<Front<'slot, 'owner, T, I, G>, slab::Vacancy> {
        // SAFETY: the original group and header outlive the short exclusive claim.
        let owner = unsafe { self.group.as_ref() };
        let Some(pointer) = ptr::NonNull::new(owner.free.get()) else {
            return Err(if owner.admission.get() & !LEASED == 0 {
                slab::Vacancy::IdentityExhausted
            } else {
                slab::Vacancy::Full
            });
        };
        Ok(Front {
            vacancy: Vacant {
                entry: pointer,
                owner,
            },
            slots: marker::PhantomData,
        })
    }
}

impl<'slot, 'owner, T: Copy, const I: u32, const G: u32> Front<'slot, 'owner, T, I, G> {
    fn detach(self) -> Vacant<'owner, T, I, G> {
        let vacancy = self.vacancy;
        // SAFETY: front exclusively retains this original free head.
        let next = unsafe { vacancy.entry.as_ref() }.word.get();
        vacancy.owner.free.set(next.cast());
        vacancy
    }

    pub(in crate::driver::retained::flight) fn index(&self) -> u32 {
        // SAFETY: the original head is live and remains exclusively claimed.
        unsafe { self.vacancy.entry.as_ref() }.index
    }

    pub(in crate::driver::retained::flight) fn take(self) -> super::Vacant<'slot, 'owner, T, I, G> {
        super::Vacant {
            vacant: Lease::open(super::Release(self.detach(), marker::PhantomData), ()),
        }
    }

    pub(in crate::driver::retained::flight) fn reserve(
        self,
        value: T,
    ) -> super::Reserved<'owner, T, I, G> {
        super::Reserved {
            live: Lease::open(super::Release(self.detach().occupy(value), ()), ()),
        }
    }

    pub(in crate::driver::retained::flight) unsafe fn backing<B>(&mut self) -> *mut B {
        // SAFETY: the typed group admitted this layout. Keep the original
        // full-cell pointer while projecting only its uninitialized backing.
        unsafe {
            (*self.vacancy.entry.cast::<Cell<T, B, I, G>>().as_ptr())
                .backing
                .get()
                .cast()
        }
    }

    pub(in crate::driver::retained::flight) fn occupy(
        self,
        value: T,
    ) -> ptr::NonNull<Entry<T, I, G>> {
        let pointer = self.vacancy.entry;
        let _ = self.detach().occupy(value);
        pointer
    }
}

impl<'a, T: Copy, const I: u32, const G: u32> Vacant<'a, T, I, G> {
    pub(super) fn occupy(self, value: T) -> Live<'a, T, I, G> {
        // SAFETY: the original owned remains exclusively vacant.
        let entry = unsafe { self.entry.as_ref() };
        entry.value.set(mem::MaybeUninit::new(value));
        entry.word.set(
            ptr::from_ref(self.owner)
                .cast_mut()
                .map_addr(|address| address | ATTACHED | PENDING),
        );
        Live {
            entry: self.entry,
            invariant: marker::PhantomData,
        }
    }

    pub(super) fn release(self) {
        // SAFETY: this vacancy owns the original unoccupied slot for its group.
        unsafe { Entry::return_free(self.entry, self.owner) };
    }
}

impl<'a, T: Copy, const I: u32, const G: u32> Live<'a, T, I, G> {
    fn get(&self) -> &Entry<T, I, G> {
        // SAFETY: this capability retains the original stable native entry.
        unsafe { self.entry.as_ref() }
    }

    pub(super) fn is_pending(&self) -> bool {
        self.get().is_pending()
    }

    pub(super) fn value(&self) -> T {
        // SAFETY: occupancy retains initialized metadata until consuming release.
        unsafe { self.get().value.get().assume_init() }
    }

    pub(super) fn echo(&self) -> Echo<T, I, G> {
        Echo::from_parts(self.get().index, self.get().generation.get())
    }

    pub(super) fn release<const DETACH: bool>(self) {
        let tag = self.get().word.get();
        if DETACH {
            self.clear::<ATTACHED>(tag, tag.addr() & FLAGS == ATTACHED);
        } else {
            self.clear::<{ ATTACHED | PENDING }>(tag, tag.addr() & BOUND == 0);
        }
    }

    fn clear<const BITS: usize>(self, tagged: *mut Group<T, I, G>, recycle: bool) {
        if recycle {
            self.recycle(tagged);
        } else {
            self.get()
                .word
                .set(tagged.map_addr(|address| address & !BITS));
        }
    }

    fn recycle(self, tagged: *mut Group<T, I, G>) {
        // SAFETY: this consuming capability retains its aligned group until release.
        let owner = unsafe { &*tagged.map_addr(|address| address & !FLAGS) };
        let next = self.get().generation.get().checked_add(1);
        let Some(next) = next.filter(|next| next.get() <= generation_max::<G>()) else {
            self.get().word.set(ptr::without_provenance_mut(RETIRED));
            owner.admission.set(owner.admission.get() - 1);
            return;
        };
        self.get().generation.set(next);
        Vacant {
            entry: self.entry,
            owner,
        }
        .release();
    }
}

impl<T: Copy, const I: u32, const G: u32> Bound<'_, T, I, G> {
    pub(super) fn echo(&self) -> Echo<T, I, G> {
        self.live.echo()
    }
    pub(super) fn value(&self) -> T {
        self.live.value()
    }

    pub(super) fn terminal(&self) {
        let pointer = self.live.get().word.get();
        self.live
            .get()
            .word
            .set(pointer.map_addr(|address| address & !PENDING));
    }

    pub(super) fn is_group(&self, header: *const ()) -> bool {
        self.live
            .get()
            .word
            .get()
            .map_addr(|address| address & !FLAGS)
            .cast_const()
            .cast::<()>()
            == header
    }

    pub(super) fn is_attached(&self) -> bool {
        self.live.get().is_attached()
    }

    pub(super) fn into_pointer(self) -> ptr::NonNull<Entry<T, I, G>> {
        self.live.entry
    }

    pub(super) fn finish(self) {
        let tag = self.live.get().word.get();
        self.live
            .clear::<{ PENDING | BOUND }>(tag, tag.addr() & ATTACHED == 0);
    }

    pub(super) fn retain(self) {
        let tag = self.live.get().word.get();
        self.live.clear::<BOUND>(tag, tag.addr() & PENDING == 0);
    }
}

/// Owns an initialized backing and its native entry's final destruction.
#[repr(C)]
pub struct Retiring<B, const COMPLETE: bool> {
    native: Entry<Target, INDEX_BITS, GENERATION_BITS>,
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

    fn release(pointer: ptr::NonNull<Entry<Target, INDEX_BITS, GENERATION_BITS>>) {
        let live = Live {
            entry: pointer,
            invariant: marker::PhantomData,
        };
        if COMPLETE {
            let tagged = live.get().word.get();
            live.recycle(tagged);
        } else {
            live.release::<true>();
        }
    }

    pub fn take<'slot>(mut owner: slot::Occupied<'slot, Self>) -> slot::Occupied<'slot, B> {
        let pointer = ptr::NonNull::from(owner.get_mut());
        // SAFETY: the original cell contains this initialized B field with its
        // exact layout; projecting its address does not borrow native metadata.
        let backing =
            unsafe { ptr::addr_of_mut!((*pointer.as_ptr()).backing) }.cast::<mem::MaybeUninit<B>>();
        let _ = owner.into_uninit();
        Self::release(pointer.cast());
        // SAFETY: the same exclusive group loan prevents reissuance while this
        // field owner lives. Native release touched only the disjoint Entry.
        unsafe { slot::raw::Vacant::new(&mut *backing).assume_init() }
    }

    pub fn backing(&mut self) -> &mut B {
        &mut self.backing
    }

    pub fn echo(&self) -> flight::Echo {
        flight::Echo::from_inner(Echo::from_parts(
            self.native.index,
            self.native.generation.get(),
        ))
    }

    pub fn slot(&self) -> SlotIndex {
        // SAFETY: this live cell owns initialized native metadata.
        unsafe { self.native.value.get().assume_init() }.slot
    }

    pub fn epoch(&self) -> Epoch {
        // SAFETY: this live cell owns initialized native metadata.
        unsafe { self.native.value.get().assume_init() }.epoch
    }
}

impl<B, const COMPLETE: bool> Drop for Retiring<B, COMPLETE> {
    fn drop(&mut self) {
        let pointer = ptr::NonNull::from(&mut *self).cast();
        // SAFETY: the occupied owner destroys backing before its native entry.
        unsafe { mem::ManuallyDrop::drop(&mut self.backing) };
        Self::release(pointer);
    }
}

pub struct Drain<'a, B> {
    next: *mut Cell<Target, B, INDEX_BITS, GENERATION_BITS>,
    end: *mut Cell<Target, B, INDEX_BITS, GENERATION_BITS>,
    owner: marker::PhantomData<&'a mut B>,
}

impl<'a, B> Drain<'a, B> {
    pub(in crate::driver::retained::flight) unsafe fn new(
        slots: &'a mut Slots<'_, Target, INDEX_BITS, GENERATION_BITS>,
    ) -> Self {
        // SAFETY: the typed owner holds this layout and quiescent destruction.
        let extent = unsafe { slots.group.as_ref() }.extent;
        let next = unsafe { Group::cells::<B>(slots.group) };
        Self {
            next,
            end: unsafe { next.add(extent) },
            owner: marker::PhantomData,
        }
    }
}

impl<'a, B> Iterator for Drain<'a, B> {
    type Item = slot::Occupied<'a, Retiring<B, false>>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.next != self.end {
            let pointer = self.next;
            // SAFETY: the range contains disjoint cells in this original owned.
            self.next = unsafe { self.next.add(1) };
            if unsafe { &(*pointer).native }.is_attached() {
                return Some(unsafe {
                    Retiring::occupy(ptr::NonNull::new_unchecked(pointer.cast()))
                });
            }
        }
        None
    }
}

const _: () = {
    assert!(mem::size_of::<Entry<u64, 32, 32>>() == 3 * mem::size_of::<usize>());
    assert!(mem::align_of::<Entry<u64, 32, 32>>() == 8);
    assert!(mem::size_of::<Vacant<'static, u64, 32, 32>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Live<'static, u64, 32, 32>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Live<'static, u64, 32, 32>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Bound<'static, u64, 32, 32>>() == mem::size_of::<usize>());
};
