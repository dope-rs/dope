use std::{cell, marker, mem, num, ptr};

use o3::mem::{Lease, Return};

use crate::driver::retained::flight::{
    GENERATION_BITS, INDEX_BITS, Target,
    storage::{self, Echo, generation_max},
};

#[repr(C, align(8))]
pub(in crate::driver::retained::flight) struct Entry<
    T: Copy,
    const I: u32,
    const G: u32,
    V = mem::MaybeUninit<T>,
> {
    pub(super) value: cell::Cell<V>,
    word: cell::Cell<*mut super::Group<T, I, G>>,
    index: u32,
    generation: cell::Cell<num::NonZero<u32>>,
}

#[repr(C)]
pub(in super::super) struct Vacant<'slot, 'a, T: Copy, const I: u32, const G: u32> {
    pub(super) entry: ptr::NonNull<Entry<T, I, G>>,
    pub(super) owner: &'a super::Group<T, I, G>,
    pub(super) slots: marker::PhantomData<&'slot super::Slots<'a, T, I, G>>,
}

#[repr(transparent)]
pub(in super::super) struct Live<
    'a,
    T: Copy,
    const I: u32,
    const G: u32,
    const RELEASE: usize = { super::RESERVED },
> {
    entry: ptr::NonNull<Entry<T, I, G>>,
    invariant: marker::PhantomData<fn(&'a ()) -> &'a ()>,
}

pub(in crate::driver::retained::flight) struct Front<
    'slot,
    'owner,
    T: Copy,
    const I: u32,
    const G: u32,
> {
    pub(super) vacancy: Vacant<'slot, 'owner, T, I, G>,
}

impl<T: Copy, const I: u32, const G: u32, V> Entry<T, I, G, V> {
    pub(super) fn echo(&self) -> Echo<T, I, G> {
        let bits = (u64::from(self.generation.get().get()) << I) | u64::from(self.index);
        // SAFETY: admission proves the generation fits above the index and is nonzero.
        Echo {
            raw: unsafe { num::NonZero::new_unchecked(bits) },
            value: marker::PhantomData,
        }
    }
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
        self.word.get().addr() & super::FLAGS == 0
    }

    pub(super) fn is_retired(&self) -> bool {
        self.word.get().addr() == super::RETIRED
    }

    /// # Safety
    /// The unoccupied entry belongs to this group and may be issued again.
    pub(super) unsafe fn return_free(entry: ptr::NonNull<Self>, owner: &super::Group<T, I, G>) {
        // SAFETY: the original cell pointer remains valid and its native word is free.
        unsafe { entry.as_ref() }.word.set(owner.free.get().cast());
        owner.free.set(entry.as_ptr());
    }

    pub(super) fn is_pending(&self) -> bool {
        self.word.get().addr() & super::PENDING != 0
    }

    pub(super) fn is_attached(&self) -> bool {
        let address = self.word.get().addr();
        address != super::RETIRED && address & super::ATTACHED != 0
    }

    pub(super) unsafe fn finish(entry: ptr::NonNull<Self>) {
        // SAFETY: the pool retains this exact entry through native quiescence.
        let tagged = unsafe { entry.as_ref() }.word.get();
        if tagged.addr() & (super::PENDING | super::BOUND) == super::PENDING {
            let live = Live::<T, I, G> {
                entry,
                invariant: marker::PhantomData,
            };
            live.clear::<{ super::PENDING }>(tagged, tagged.addr() & super::ATTACHED == 0);
        }
    }

    pub(super) unsafe fn bind<'a>(
        entry: ptr::NonNull<Self>,
        echo: Echo<T, I, G>,
    ) -> Option<Live<'a, T, I, G, { super::BOUND }>> {
        // SAFETY: the directory retains this original full-cell pointer for 'a.
        let value = unsafe { entry.as_ref() };
        let pointer = value.word.get();
        let address = pointer.addr();
        if address & (super::PENDING | super::BOUND) != super::PENDING
            || !echo.matches(value.generation.get())
        {
            return None;
        }
        value
            .word
            .set(pointer.map_addr(|address| address | super::BOUND));
        Some(Live {
            entry,
            invariant: marker::PhantomData,
        })
    }
}

impl<'slot, 'a, T: Copy, const I: u32, const G: u32> Front<'slot, 'a, T, I, G> {
    fn detach(self) -> Vacant<'slot, 'a, T, I, G> {
        let vacancy = self.vacancy;
        // SAFETY: this front retains the original free head until removal.
        let next = unsafe { vacancy.entry.as_ref() }.word.get();
        vacancy.owner.free.set(next.cast());
        vacancy
    }

    pub(in super::super) fn take(self) -> storage::Vacant<'slot, 'a, T, I, G> {
        storage::Vacant {
            vacant: Lease::open(self.detach(), ()),
        }
    }

    pub(in crate::driver::retained::flight) fn reserve(
        self,
        value: T,
    ) -> storage::Reserved<'a, T, I, G> {
        storage::Reserved {
            live: Lease::open(self.detach().occupy(value), ()),
        }
    }

    pub(in crate::driver::retained::flight) fn occupy(
        self,
        value: T,
    ) -> ptr::NonNull<Entry<T, I, G>> {
        self.detach().occupy(value).entry
    }

    pub(in crate::driver::retained::flight) fn index(&self) -> u32 {
        // SAFETY: the group retains the claimed entry.
        unsafe { self.vacancy.entry.as_ref() }.index
    }

    pub(in crate::driver::retained::flight) unsafe fn backing<B>(&mut self) -> *mut B {
        // SAFETY: the typed caller admitted B and its exclusive cell. Derive
        // the field from the original full-cell pointer, not an Entry borrow.
        unsafe {
            (*self
                .vacancy
                .entry
                .cast::<super::Cell<T, B, I, G>>()
                .as_ptr())
            .backing
            .get()
            .cast()
        }
    }
}

impl<'a, T: Copy, const I: u32, const G: u32> Vacant<'_, 'a, T, I, G> {
    pub(in super::super) fn occupy(self, value: T) -> Live<'a, T, I, G> {
        // SAFETY: the original owned remains exclusively vacant.
        let entry = unsafe { self.entry.as_ref() };
        entry.value.set(mem::MaybeUninit::new(value));
        entry.word.set(
            ptr::from_ref(self.owner)
                .cast_mut()
                .map_addr(|address| address | super::ATTACHED | super::PENDING),
        );
        Live {
            entry: self.entry,
            invariant: marker::PhantomData,
        }
    }
}

impl<T: Copy, const I: u32, const G: u32> Return for Vacant<'_, '_, T, I, G> {
    type Item = ();

    fn return_item(self, (): ()) {
        // SAFETY: a detached vacancy owns the unoccupied slot for its group.
        unsafe { Entry::return_free(self.entry, self.owner) };
    }
}

impl<'a, T: Copy, const I: u32, const G: u32> Live<'a, T, I, G> {
    pub(in super::super) fn submit(self) -> Live<'a, T, I, G, { super::ATTACHED }> {
        Live {
            entry: self.entry,
            invariant: self.invariant,
        }
    }
}

impl<T: Copy, const I: u32, const G: u32, const RELEASE: usize> Return
    for Live<'_, T, I, G, RELEASE>
{
    type Item = ();

    fn return_item(self, (): ()) {
        let tagged = self.get().word.get();
        let flags = tagged.addr() & super::FLAGS;
        let recycle = match RELEASE {
            super::ATTACHED => flags == super::ATTACHED,
            super::BOUND => flags & super::PENDING == 0,
            _ => flags & super::BOUND == 0,
        };
        self.clear::<RELEASE>(tagged, recycle);
    }
}

impl<T: Copy, const I: u32, const G: u32, const RELEASE: usize> Live<'_, T, I, G, RELEASE> {
    fn get(&self) -> &Entry<T, I, G> {
        // SAFETY: this capability retains the original stable native entry.
        unsafe { self.entry.as_ref() }
    }

    pub(in super::super) fn is_pending(&self) -> bool {
        self.get().is_pending()
    }

    pub(in super::super) fn value(&self) -> T {
        // SAFETY: occupancy retains initialized metadata until consuming release.
        unsafe { self.get().value.get().assume_init() }
    }

    pub(in super::super) fn echo(&self) -> Echo<T, I, G> {
        self.get().echo()
    }

    fn clear<const BITS: usize>(self, tagged: *mut super::Group<T, I, G>, recycle: bool) {
        if recycle {
            self.recycle(tagged);
        } else {
            self.get()
                .word
                .set(tagged.map_addr(|address| address & !BITS));
        }
    }

    fn recycle(self, tagged: *mut super::Group<T, I, G>) {
        // SAFETY: this consuming capability retains its aligned group until release.
        let owner = unsafe { &*tagged.map_addr(|address| address & !super::FLAGS) };
        let next = self.get().generation.get().checked_add(1);
        let Some(next) = next.filter(|next| next.get() <= generation_max::<G>()) else {
            self.get()
                .word
                .set(ptr::without_provenance_mut(super::RETIRED));
            owner.admission.set(owner.admission.get() - 1);
            return;
        };
        self.get().generation.set(next);
        // SAFETY: no pending, bound or attached capability survives recycling.
        unsafe { Entry::return_free(self.entry, owner) };
    }
}

impl<T: Copy, const I: u32, const G: u32> Live<'_, T, I, G, { super::BOUND }> {
    pub(in super::super) fn terminal(&self) {
        let pointer = self.get().word.get();
        self.get()
            .word
            .set(pointer.map_addr(|address| address & !super::PENDING));
    }

    pub(in super::super) fn attachment(&self, slots: &super::Slots<'_, T, I, G>) -> Option<bool> {
        let bits = self.get().word.get().addr();
        if bits & !super::FLAGS == slots.group.addr().get() {
            Some(bits & super::ATTACHED != 0)
        } else {
            None
        }
    }

    pub(in super::super) fn into_pointer(self) -> ptr::NonNull<Entry<T, I, G>> {
        self.entry
    }

    pub(in super::super) fn finish(self) {
        let tag = self.get().word.get();
        self.clear::<{ super::PENDING | super::BOUND }>(tag, tag.addr() & super::ATTACHED == 0);
    }
}

impl Live<'_, Target, INDEX_BITS, GENERATION_BITS, { super::ATTACHED }> {
    /// # Safety
    /// This original occupied pointer transfers its sole backing retirement.
    pub(in super::super) unsafe fn reclaim<const COMPLETE: bool>(
        pointer: ptr::NonNull<Entry<Target, INDEX_BITS, GENERATION_BITS>>,
    ) {
        let live = Self {
            entry: pointer,
            invariant: marker::PhantomData,
        };
        if COMPLETE {
            let tagged = live.get().word.get();
            live.recycle(tagged);
        } else {
            live.return_item(());
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Entry<u64, 32, 32>>() == 3 * mem::size_of::<usize>());
    assert!(mem::align_of::<Entry<u64, 32, 32>>() == 8);
    assert!(mem::size_of::<Vacant<'static, 'static, u64, 32, 32>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Live<'static, u64, 32, 32>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Live<'static, u64, 32, 32>>>() == mem::size_of::<usize>());
    assert!(
        mem::size_of::<Live<'static, u64, 32, 32, { super::BOUND }>>() == mem::size_of::<usize>()
    );
};
