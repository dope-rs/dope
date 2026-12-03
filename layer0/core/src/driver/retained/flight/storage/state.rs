use std::{alloc::Layout, cell, marker, mem, num, ptr};

use o3::{
    alloc,
    base::num::Epoch,
    depot::arena::slab,
    mem::{Lease, slot},
};

use crate::driver::route::indices::SlotIndex;

use crate::driver::retained::flight::{
    self, GENERATION_BITS, INDEX_BITS, Target,
    storage::{Echo, generation_max, index_limit},
};

const ATTACHED: usize = 1;
const PENDING: usize = 2;
const BOUND: usize = 4;
const FLAGS: usize = ATTACHED | PENDING | BOUND;
const RETIRED: usize = ATTACHED | BOUND;
const LEASED: u64 = 1 << 63;
const EMPTY: u64 = 1 << 62;

#[repr(C, align(8))]
pub(in crate::driver::retained::flight) struct Entry<T: Copy, const I: u32, const G: u32> {
    value: cell::Cell<mem::MaybeUninit<T>>,
    word: cell::UnsafeCell<Word<T, I, G>>,
    index: u32,
    generation: cell::Cell<num::NonZero<u32>>,
}

union Word<T: Copy, const I: u32, const G: u32> {
    free: mem::ManuallyDrop<Option<Link<T, I, G>>>,
    occupied: *mut Header<T, I, G>,
}

#[repr(transparent)]
struct Link<T: Copy, const I: u32, const G: u32>(ptr::NonNull<Entry<T, I, G>>);

#[repr(align(8))]
pub(super) struct Header<T: Copy, const I: u32, const G: u32> {
    free: cell::Cell<Option<Link<T, I, G>>>,
    admission: cell::Cell<u64>,
}

#[repr(C)]
pub(in crate::driver::retained::flight) struct Cell<T: Copy, B, const I: u32, const G: u32> {
    native: Entry<T, I, G>,
    backing: cell::UnsafeCell<mem::MaybeUninit<B>>,
}

#[repr(C)]
pub(super) struct Group<T: Copy, const I: u32, const G: u32> {
    header: Header<T, I, G>,
    next: Option<Allocation<T, I, G>>,
    layout: Layout,
    extent: usize,
}

pub(super) struct Allocation<T: Copy, const I: u32, const G: u32>(
    pub(super) ptr::NonNull<Group<T, I, G>>,
);

#[repr(C)]
struct Inline<T: Copy, B, const I: u32, const G: u32> {
    group: Group<T, I, G>,
    cells: [Cell<T, B, I, G>; 0],
}

#[repr(C)]
pub(super) struct Vacant<'a, T: Copy, const I: u32, const G: u32> {
    entry: ptr::NonNull<Entry<T, I, G>>,
    owner: &'a Header<T, I, G>,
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
    const fn new(index: u32) -> Self {
        Self {
            value: cell::Cell::new(mem::MaybeUninit::uninit()),
            word: cell::UnsafeCell::new(Word {
                free: mem::ManuallyDrop::new(None),
            }),
            index,
            generation: cell::Cell::new(num::NonZero::<u32>::MIN),
        }
    }

    fn pointer(&self) -> *mut Header<T, I, G> {
        // SAFETY: both union fields have the nullable-pointer representation.
        unsafe { (*self.word.get()).occupied }
    }

    fn set(&self, pointer: *mut Header<T, I, G>) {
        // SAFETY: the live capability owns this occupied union variant.
        unsafe { (*self.word.get()).occupied = pointer };
    }

    pub(super) fn is_pending(&self) -> bool {
        self.pointer().addr() & PENDING != 0
    }

    fn is_attached(&self) -> bool {
        let address = self.pointer().addr();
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
        let pointer = value.pointer();
        let address = pointer.addr();
        if address & (PENDING | BOUND) != PENDING || value.generation.get() != expected {
            return None;
        }
        value.set(pointer.map_addr(|address| address | BOUND));
        Some(Bound {
            live: Live {
                entry,
                invariant: marker::PhantomData,
            },
        })
    }
}

impl<T: Copy, const I: u32, const G: u32> Group<T, I, G> {
    fn layout<B>(extent: usize) -> Result<Layout, alloc::Overflow> {
        let cells = Layout::array::<Cell<T, B, I, G>>(extent).map_err(|_| alloc::Overflow)?;
        let (layout, _) = Layout::new::<Self>()
            .extend(cells)
            .map_err(|_| alloc::Overflow)?;
        Ok(layout.pad_to_align())
    }

    pub(super) fn try_new<B>(
        start: usize,
        extent: usize,
    ) -> Result<Allocation<T, I, G>, alloc::Error> {
        let end = start.checked_add(extent).ok_or(alloc::Overflow)?;
        if end > index_limit::<I>() {
            return Err(alloc::Error::Overflow);
        }
        let layout = Self::layout::<B>(extent)?;
        let pointer = alloc::raw::LayoutExt::try_allocate::<Self>(layout)?;
        // SAFETY: the checked layout contains Group and exactly extent cells.
        // Only native metadata is initialized; backing is initialized on admission.
        unsafe {
            pointer.as_ptr().write(Self {
                header: Header {
                    free: cell::Cell::new(None),
                    admission: cell::Cell::new(0),
                },
                next: None,
                layout,
                extent,
            });
            let cells = Self::cells::<B>(pointer);
            for offset in 0..extent {
                cells.add(offset).write(Cell {
                    native: Entry::new((start + offset) as u32),
                    backing: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
                });
            }
        }
        Ok(Allocation(pointer))
    }

    unsafe fn cells<B>(base: ptr::NonNull<Self>) -> *mut Cell<T, B, I, G> {
        // SAFETY: typed acquisition admitted this layout. Keep the original
        // owned pointer while projecting the disjoint cell tail.
        unsafe {
            base.cast::<u8>()
                .add(mem::offset_of!(Inline<T, B, I, G>, cells))
                .cast()
                .as_ptr()
        }
    }

    pub(super) fn select<'a, B>(
        groups: &'a cell::UnsafeCell<Option<Allocation<T, I, G>>>,
        capacity: usize,
    ) -> Option<Slots<'a, T, I, G>> {
        // SAFETY: preparation exclusively owns topology and group admission.
        let mut next = unsafe { &*groups.get() }.as_ref().map(|group| group.0);
        let mut selected = None;
        let mut best = usize::MAX;
        'groups: while let Some(pointer) = next {
            // SAFETY: the arena owns each linked owned until destruction.
            let group = unsafe { pointer.as_ref() };
            next = group.next.as_ref().map(|group| group.0);
            if group.extent < capacity
                || group.header.admission.get() & LEASED != 0
                || Self::layout::<B>(group.extent).ok() != Some(group.layout)
            {
                continue;
            }
            let mut count = 0;
            // SAFETY: the layout comparison proves this complete cell stride.
            let cells = unsafe { Self::cells::<B>(pointer) };
            for index in 0..group.extent {
                let address = unsafe { &(*cells.add(index)).native }.pointer().addr();
                if address & FLAGS == 0 {
                    count += 1;
                } else if address != RETIRED {
                    continue 'groups;
                }
            }
            if count >= capacity && count < best {
                selected = Some(pointer);
                best = count;
                if count == capacity {
                    break;
                }
            }
        }
        // SAFETY: selection admitted the exact layout, no live backing and capacity.
        Some(unsafe { Self::activate::<B>(selected?, capacity) })
    }

    unsafe fn activate<'a, B>(pointer: ptr::NonNull<Self>, capacity: usize) -> Slots<'a, T, I, G> {
        // SAFETY: preparation owns this original group's admission until published.
        let group = unsafe { pointer.as_ref() };
        let header = &group.header;
        let state = if capacity == 0 {
            EMPTY
        } else {
            capacity as u64
        };
        header.admission.set(LEASED | state);
        header.free.set(None);
        let mut left = capacity;
        let cells = unsafe { Self::cells::<B>(pointer) };
        for index in (0..group.extent).rev() {
            if left == 0 {
                break;
            }
            // SAFETY: retain the original owned pointer, not a narrowed &Entry.
            let entry: ptr::NonNull<Entry<T, I, G>> =
                unsafe { ptr::NonNull::new_unchecked(cells.add(index).cast()) };
            if unsafe { entry.as_ref() }.pointer().addr() & FLAGS == 0 {
                Vacant {
                    entry,
                    owner: header,
                }
                .release();
                left -= 1;
            }
        }
        Slots {
            group: pointer,
            owner: marker::PhantomData,
        }
    }

    pub(super) fn publish<'a, B>(
        groups: &'a cell::UnsafeCell<Option<Allocation<T, I, G>>>,
        dir: &mut Vec<ptr::NonNull<Entry<T, I, G>>>,
        owned: Allocation<T, I, G>,
        capacity: usize,
    ) -> Slots<'a, T, I, G> {
        let pointer = owned.0;
        // SAFETY: preparation owns topology and reserved the entire directory
        // growth. Cells keep the original owned provenance through every reuse.
        unsafe {
            let group = pointer.as_ptr();
            let extent = (*group).extent;
            (*group).next = (*groups.get()).take();
            *groups.get() = Some(owned);
            let cells = Self::cells::<B>(pointer);
            let len = dir.len();
            for index in 0..extent {
                dir.as_mut_ptr()
                    .add(len + index)
                    .write(ptr::NonNull::new_unchecked(cells.add(index).cast()));
            }
            dir.set_len(len + extent);
            Self::activate::<B>(pointer, capacity)
        }
    }
}

impl<T: Copy, const I: u32, const G: u32> Drop for Allocation<T, I, G> {
    fn drop(&mut self) {
        // SAFETY: the arena unlinks next first; unpublished groups have no next.
        // Typed backing destruction precedes release of its owning group.
        unsafe {
            let layout = self.0.as_ref().layout;
            self.0.as_ptr().drop_in_place();
            alloc::raw::LayoutExt::deallocate(layout, self.0);
        }
    }
}

pub(super) fn drop_groups<T: Copy, const I: u32, const G: u32>(
    groups: &mut Option<Allocation<T, I, G>>,
) {
    while let Some(owned) = groups.take() {
        // SAFETY: arena destruction exclusively owns each linked owned.
        *groups = unsafe { &mut *owned.0.as_ptr() }.next.take();
        drop(owned);
    }
}

impl<T: Copy, const I: u32, const G: u32> Header<T, I, G> {
    pub(super) fn release(&self) {
        self.admission.set(self.admission.get() & !LEASED);
    }
}

/// A leased group of reusable flight slots.
#[repr(transparent)]
pub struct Slots<'owner, T: Copy, const INDEX_BITS: u32 = 32, const GENERATION_BITS: u32 = 32> {
    group: ptr::NonNull<Group<T, INDEX_BITS, GENERATION_BITS>>,
    owner: marker::PhantomData<&'owner super::Flights<T, INDEX_BITS, GENERATION_BITS>>,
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
        self.header().release();
    }
}

impl<'owner, T: Copy, const I: u32, const G: u32> Slots<'owner, T, I, G> {
    pub(super) fn header(&self) -> &Header<T, I, G> {
        // SAFETY: the group lease retains this original owned for 'owner.
        unsafe { &self.group.as_ref().header }
    }

    pub(in crate::driver::retained::flight) fn as_ptr(&self) -> *const () {
        self.group.as_ptr().cast()
    }

    /// # Safety
    /// No access to this group's free list may occur before the loan ends.
    pub(in crate::driver::retained::flight) unsafe fn front<'slot>(
        &'slot self,
    ) -> Result<Front<'slot, 'owner, T, I, G>, slab::Vacancy> {
        // SAFETY: the original group and header outlive the short exclusive claim.
        let owner = unsafe { &self.group.as_ref().header };
        let head = unsafe { &*owner.free.as_ptr() };
        let Some(Link(pointer)) = head.as_ref() else {
            return Err(if owner.admission.get() & !LEASED == 0 {
                slab::Vacancy::IdentityExhausted
            } else {
                slab::Vacancy::Full
            });
        };
        Ok(Front {
            vacancy: Vacant {
                entry: *pointer,
                owner,
            },
            slots: marker::PhantomData,
        })
    }

    pub(in crate::driver::retained::flight) unsafe fn tail<B>(
        &mut self,
    ) -> (*mut Cell<T, B, I, G>, usize) {
        // SAFETY: only the private matching typed Prepared creates this owner.
        let extent = unsafe { self.group.as_ref() }.extent;
        (unsafe { Group::cells::<B>(self.group) }, extent)
    }
}

impl<'slot, 'owner, T: Copy, const I: u32, const G: u32> Front<'slot, 'owner, T, I, G> {
    fn detach(self) -> Vacant<'owner, T, I, G> {
        let vacancy = self.vacancy;
        // SAFETY: front exclusively retains this original free head.
        let next =
            unsafe { mem::ManuallyDrop::take(&mut (*vacancy.entry.as_ref().word.get()).free) };
        vacancy.owner.free.set(next);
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
        entry.set(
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
        let head = self.owner.free.as_ptr();
        // SAFETY: native metadata and header are disjoint. The original full-cell
        // pointer survives the free-list move without narrowing through &Entry.
        unsafe {
            self.entry.as_ref().word.get().write(Word {
                free: mem::ManuallyDrop::new(head.read()),
            });
            head.write(Some(Link(self.entry)));
        }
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

    pub(super) fn detach(self) {
        let pointer = self.get().pointer();
        if pointer.addr() & FLAGS == ATTACHED {
            self.recycle();
        } else {
            self.get()
                .set(pointer.map_addr(|address| address & !ATTACHED));
        }
    }

    pub(super) fn release(self) {
        let pointer = self.get().pointer();
        if pointer.addr() & BOUND != 0 {
            self.get()
                .set(pointer.map_addr(|address| address & !(ATTACHED | PENDING)));
        } else {
            self.recycle();
        }
    }

    fn recycle(self) {
        let owner = self.get().pointer().map_addr(|address| address & !FLAGS);
        // SAFETY: this consuming capability retains its aligned owner until release.
        let owner: &Header<T, I, G> = unsafe { &*owner };
        let next = self.get().generation.get().checked_add(1);
        let Some(next) = next.filter(|next| next.get() <= generation_max::<G>()) else {
            self.get().set(ptr::without_provenance_mut(RETIRED));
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
        let pointer = self.live.get().pointer();
        self.live
            .get()
            .set(pointer.map_addr(|address| address & !PENDING));
    }

    pub(super) fn is_group(&self, header: *const ()) -> bool {
        self.live
            .get()
            .pointer()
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
        let live = self.live;
        let pointer = live.get().pointer();
        if pointer.addr() & ATTACHED == 0 {
            live.recycle();
        } else {
            live.get()
                .set(pointer.map_addr(|address| address & !(PENDING | BOUND)));
        }
    }

    pub(super) fn retain(self) {
        let pointer = self.live.get().pointer();
        if pointer.addr() & PENDING == 0 {
            self.live.recycle();
        } else {
            self.live
                .get()
                .set(pointer.map_addr(|address| address & !BOUND));
        }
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
            live.recycle();
        } else {
            live.detach();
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
        let (next, extent) = unsafe { slots.tail::<B>() };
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
    assert!(mem::size_of::<Header<u64, 32, 32>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Entry<u64, 32, 32>>() == 8);
    assert!(mem::align_of::<Header<u64, 32, 32>>() == 8);
    assert!(mem::size_of::<Vacant<'static, u64, 32, 32>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Live<'static, u64, 32, 32>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Live<'static, u64, 32, 32>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Bound<'static, u64, 32, 32>>() == mem::size_of::<usize>());
};
