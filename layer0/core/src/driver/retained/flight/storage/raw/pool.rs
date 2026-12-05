use std::{alloc::Layout, cell, marker, mem, ptr, slice};

use o3::alloc::{self, array::Plan};

use crate::driver::retained::flight::storage::{Echo, Preparation, Prepared, index_limit};

const EMPTY: u64 = 1 << 62;

#[repr(C)]
pub(super) struct Cell<T: Copy, B, const I: u32, const G: u32> {
    pub(super) native: super::Entry<T, I, G>,
    pub(super) backing: cell::UnsafeCell<mem::MaybeUninit<B>>,
}

#[repr(C, align(8))]
pub(super) struct Group<T: Copy, const I: u32, const G: u32> {
    pub(super) free: cell::Cell<*mut super::Entry<T, I, G>>,
    pub(super) admission: cell::Cell<u64>,
    next: Option<Allocation<T, I, G>>,
    layout: Layout,
    pub(super) extent: usize,
}

#[repr(C)]
struct Inline<T: Copy, B, const I: u32, const G: u32> {
    group: Group<T, I, G>,
    cells: [Cell<T, B, I, G>; 0],
}

pub(in super::super) struct Allocation<T: Copy, const I: u32, const G: u32>(
    ptr::NonNull<Group<T, I, G>>,
);

pub(in super::super) struct Pool<T: Copy, const I: u32, const G: u32> {
    head: cell::UnsafeCell<Option<Allocation<T, I, G>>>,
    directory: cell::UnsafeCell<Vec<ptr::NonNull<super::Entry<T, I, G>>>>,
}

impl<T: Copy, const I: u32, const G: u32> Group<T, I, G> {
    fn layout<B>(extent: usize) -> Result<Layout, alloc::Overflow> {
        let cells = Layout::array::<Cell<T, B, I, G>>(extent)
            .ok()
            .ok_or(alloc::Overflow)?;
        let (layout, _) = Layout::new::<Self>()
            .extend(cells)
            .ok()
            .ok_or(alloc::Overflow)?;
        Ok(layout.pad_to_align())
    }

    fn admission(capacity: usize) -> u64 {
        super::LEASED
            | if capacity == 0 {
                EMPTY
            } else {
                capacity as u64
            }
    }

    fn first<B>(base: ptr::NonNull<Self>) -> *mut Cell<T, B, I, G> {
        base.as_ptr()
            .cast::<u8>()
            .wrapping_add(mem::offset_of!(Inline<T, B, I, G>, cells))
            .cast()
    }

    pub(super) unsafe fn cells<'a, B>(
        base: ptr::NonNull<Self>,
    ) -> &'a [cell::UnsafeCell<Cell<T, B, I, G>>] {
        // SAFETY: initialization wrote every native header in this exact layout.
        // Backings may be uninitialized and remain individually mutable across the loan.
        unsafe { slice::from_raw_parts(Self::first::<B>(base).cast(), base.as_ref().extent) }
    }
}

impl<T: Copy, B, const I: u32, const G: u32> Cell<T, B, I, G> {
    pub(super) fn entry(cell: &cell::UnsafeCell<Self>) -> ptr::NonNull<super::Entry<T, I, G>> {
        // SAFETY: each complete cell begins with its native super::Entry. Keep its full provenance.
        unsafe { ptr::NonNull::new_unchecked(cell.get().cast()) }
    }
}

impl<T: Copy, const I: u32, const G: u32> Allocation<T, I, G> {
    fn try_new<B>(
        end: &mut usize,
        capacity: usize,
        rest: Option<usize>,
    ) -> Result<Self, alloc::Error> {
        let start = *end;
        let required = start.checked_add(capacity).ok_or(alloc::Overflow)?;
        let limit = index_limit::<I>();
        if required > limit {
            return Err(alloc::Error::Overflow);
        }
        let extent = match rest {
            Some(tail) if capacity != 0 => capacity
                .checked_next_power_of_two()
                .filter(|extent| *extent <= (limit - start).saturating_sub(tail))
                .unwrap_or(capacity),
            Some(_) | None => capacity,
        };
        let layout = Group::<T, I, G>::layout::<B>(extent)?;
        let group = alloc::raw::LayoutExt::try_allocate::<Group<T, I, G>>(layout)?;
        // SAFETY: extent fits the index domain and the checked allocation.
        // Only the issued suffix is reachable from the group's free head.
        unsafe {
            let cells = Group::first::<B>(group);
            let free = if capacity == 0 {
                ptr::null_mut()
            } else {
                cells.add(extent - capacity).cast()
            };
            group.as_ptr().write(Group {
                free: cell::Cell::new(free),
                admission: cell::Cell::new(Group::<T, I, G>::admission(capacity)),
                next: None,
                layout,
                extent,
            });
            let mut next = ptr::null_mut();
            for offset in (0..extent).rev() {
                let cell = cells.add(offset);
                cell.write(Cell {
                    native: super::Entry::new((start + offset) as u32, next),
                    backing: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
                });
                next = cell.cast();
            }
        }
        *end = start + extent;
        Ok(Self(group))
    }
}

impl<T: Copy, const I: u32, const G: u32> Drop for Allocation<T, I, G> {
    fn drop(&mut self) {
        // SAFETY: the pool unlinks next first. Unpublished groups have no next.
        // Backing destruction precedes release of its owning group.
        unsafe {
            let layout = self.0.as_ref().layout;
            self.0.as_ptr().drop_in_place();
            alloc::raw::LayoutExt::deallocate(layout, self.0);
        }
    }
}

impl<T: Copy, const I: u32, const G: u32> Pool<T, I, G> {
    pub(in super::super) const fn new() -> Self {
        Self {
            head: cell::UnsafeCell::new(None),
            directory: cell::UnsafeCell::new(Vec::new()),
        }
    }

    fn directory(&self) -> &Vec<ptr::NonNull<super::Entry<T, I, G>>> {
        // SAFETY: publication holds the sole preparation loan. Directory reads
        // are short-lived, and completions retain the entries themselves.
        unsafe { &*self.directory.get() }
    }

    pub(in super::super) fn len(&self) -> usize {
        self.directory().len()
    }

    pub(in super::super) fn try_plan(
        &self,
        required: usize,
    ) -> Result<Option<Vec<ptr::NonNull<super::Entry<T, I, G>>>>, alloc::Error> {
        let dir = self.directory();
        if required <= dir.capacity() {
            return Ok(None);
        }
        let mut next: Vec<_> = Plan::try_reserve(dir.capacity(), required)?.try_vec()?;
        // SAFETY: the disjoint plan fits the original initialized prefix.
        unsafe {
            ptr::copy_nonoverlapping(dir.as_ptr(), next.as_mut_ptr(), dir.len());
            next.set_len(dir.len());
        }
        Ok(Some(next))
    }

    pub(in super::super) fn is_pending(&self) -> bool {
        self.directory().iter().any(|entry| {
            // SAFETY: this pool owns every stable entry in its directory.
            unsafe { entry.as_ref() }.is_pending()
        })
    }

    pub(in super::super) fn finish(&self) {
        for &entry in self.directory() {
            // SAFETY: finalization retains the pool and its entries.
            unsafe { super::Entry::finish(entry) };
        }
    }

    pub(in super::super) fn bind(
        &self,
        echo: Echo<T, I, G>,
    ) -> Option<super::Live<'_, T, I, G, { super::BOUND }>> {
        let entry = *self.directory().get(echo.index() as usize)?;
        // SAFETY: this pool retains the original allocation for the returned loan.
        unsafe { super::Entry::bind(entry, echo) }
    }

    pub(in super::super) fn prepare<B>(
        &self,
        end: &mut usize,
        capacity: usize,
        rest: Option<usize>,
    ) -> Result<Preparation<'_, T, I, G>, alloc::Error> {
        if let Some(slots) = self.select::<B>(capacity) {
            return Ok(Preparation::Reuse(slots));
        }
        let room = if mem::size_of::<B>() == 0 { rest } else { None };
        Ok(Preparation::New(Allocation::try_new::<B>(
            end, capacity, room,
        )?))
    }

    fn select<B>(&self, capacity: usize) -> Option<super::Slots<'_, T, I, G>> {
        // SAFETY: preparation exclusively owns topology and group admission.
        let mut next = unsafe { &*self.head.get() }.as_ref().map(|group| group.0);
        let mut selected = None;
        let mut best = usize::MAX;
        'groups: while let Some(pointer) = next {
            // SAFETY: the pool owns each linked group until destruction.
            let group = unsafe { pointer.as_ref() };
            next = group.next.as_ref().map(|group| group.0);
            if group.extent < capacity
                || group.admission.get() & super::LEASED != 0
                || Group::<T, I, G>::layout::<B>(group.extent).ok() != Some(group.layout)
            {
                continue;
            }
            let mut count = 0;
            // SAFETY: the layout comparison proves the complete cell stride.
            for cell in unsafe { Group::cells::<B>(pointer) } {
                let entry = unsafe { Cell::entry(cell).as_ref() };
                if entry.is_free() {
                    count += 1;
                } else if !entry.is_retired() {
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
        // SAFETY: selection admitted this layout with at least capacity free entries.
        let pointer = selected?;
        let group = unsafe { pointer.as_ref() };
        group.admission.set(Group::<T, I, G>::admission(capacity));
        group.free.set(ptr::null_mut());
        let cells = unsafe { Group::cells::<B>(pointer) };
        let mut left = capacity;
        for cell in cells.iter().rev() {
            if left == 0 {
                break;
            }
            let entry = Cell::entry(cell);
            if unsafe { entry.as_ref() }.is_free() {
                unsafe { super::Entry::return_free(entry, group) };
                left -= 1;
            }
        }
        Some(super::Slots {
            group: pointer,
            owner: marker::PhantomData,
        })
    }

    pub(in super::super) fn commit<'owner, const GROUPS: usize, B>(
        staged: Prepared<'_, 'owner, T, I, G, GROUPS, B>,
    ) -> [super::Slots<'owner, T, I, G>; GROUPS] {
        // SAFETY: the consumed preparation owns publication into this exact pool.
        // All directory borrows end before committing and this leaf calls no user code.
        let pool = &staged.arena.groups;
        let dir = unsafe { &mut *pool.directory.get() };
        if let Some(next) = staged.directory {
            *dir = next;
        }
        let mut index = 0;
        staged.states.map(|state| {
            index += 1;
            match state {
                Preparation::Reuse(slots) => slots,
                Preparation::New(owned) if index == GROUPS => pool.publish::<B>(dir, owned),
                Preparation::New(owned) => pool.publish::<()>(dir, owned),
            }
        })
    }

    fn publish<B>(
        &self,
        dir: &mut Vec<ptr::NonNull<super::Entry<T, I, G>>>,
        owned: Allocation<T, I, G>,
    ) -> super::Slots<'_, T, I, G> {
        let pointer = owned.0;
        // SAFETY: preparation owns topology and reserved the entire directory
        // growth. The group's issued free list was initialized before publication.
        unsafe {
            let group = pointer.as_ptr();
            let extent = (*group).extent;
            (*group).next = (*self.head.get()).take();
            *self.head.get() = Some(owned);
            let cells = Group::cells::<B>(pointer);
            let len = dir.len();
            for (index, cell) in cells.iter().enumerate() {
                dir.as_mut_ptr().add(len + index).write(Cell::entry(cell));
            }
            dir.set_len(len + extent);
        }
        super::Slots {
            group: pointer,
            owner: marker::PhantomData,
        }
    }
}

impl<T: Copy, const I: u32, const G: u32> Drop for Pool<T, I, G> {
    fn drop(&mut self) {
        let head = self.head.get_mut();
        while let Some(owned) = head.take() {
            // SAFETY: destruction exclusively owns the linked groups.
            *head = unsafe { &mut *owned.0.as_ptr() }.next.take();
        }
    }
}

const _: () = {
    assert!(mem::offset_of!(Group<u64, 32, 32>, next) == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Group<u64, 32, 32>>() == 8);
};
