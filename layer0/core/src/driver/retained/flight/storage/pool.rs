use std::{alloc::Layout, cell, marker, mem, ptr};

use o3::alloc;

use crate::driver::retained::flight::storage::{
    Preparation, index_limit,
    state::{Entry, Slots},
};

pub(super) const LEASED: u64 = 1 << 63;
const EMPTY: u64 = 1 << 62;

#[repr(C)]
pub(super) struct Cell<T: Copy, B, const I: u32, const G: u32> {
    pub(super) native: Entry<T, I, G>,
    pub(super) backing: cell::UnsafeCell<mem::MaybeUninit<B>>,
}

#[repr(C, align(8))]
pub(super) struct Group<T: Copy, const I: u32, const G: u32> {
    pub(super) free: cell::Cell<*mut Entry<T, I, G>>,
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

pub(super) struct Allocation<T: Copy, const I: u32, const G: u32>(ptr::NonNull<Group<T, I, G>>);

pub(super) struct Pool<T: Copy, const I: u32, const G: u32> {
    head: cell::UnsafeCell<Option<Allocation<T, I, G>>>,
}

impl<T: Copy, const I: u32, const G: u32> Group<T, I, G> {
    fn layout<B>(extent: usize) -> Result<Layout, alloc::Overflow> {
        let cells = Layout::array::<Cell<T, B, I, G>>(extent).map_err(|_| alloc::Overflow)?;
        let (layout, _) = Layout::new::<Self>()
            .extend(cells)
            .map_err(|_| alloc::Overflow)?;
        Ok(layout.pad_to_align())
    }

    fn admission(capacity: usize) -> u64 {
        LEASED
            | if capacity == 0 {
                EMPTY
            } else {
                capacity as u64
            }
    }

    pub(super) unsafe fn cells<B>(base: ptr::NonNull<Self>) -> *mut Cell<T, B, I, G> {
        // SAFETY: the typed allocation admits this header and exact cell stride.
        unsafe {
            base.byte_add(mem::offset_of!(Inline<T, B, I, G>, cells))
                .cast()
                .as_ptr()
        }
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
            let cells = Group::cells::<B>(group);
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
                    native: Entry::new((start + offset) as u32, next),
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
    pub(super) const fn new() -> Self {
        Self {
            head: cell::UnsafeCell::new(None),
        }
    }

    pub(super) fn prepare<B>(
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

    fn select<B>(&self, capacity: usize) -> Option<Slots<'_, T, I, G>> {
        // SAFETY: preparation exclusively owns topology and group admission.
        let mut next = unsafe { &*self.head.get() }.as_ref().map(|group| group.0);
        let mut selected = None;
        let mut best = usize::MAX;
        'groups: while let Some(pointer) = next {
            // SAFETY: the pool owns each linked group until destruction.
            let group = unsafe { pointer.as_ref() };
            next = group.next.as_ref().map(|group| group.0);
            if group.extent < capacity
                || group.admission.get() & LEASED != 0
                || Group::<T, I, G>::layout::<B>(group.extent).ok() != Some(group.layout)
            {
                continue;
            }
            let mut count = 0;
            // SAFETY: the layout comparison proves the complete cell stride.
            let cells = unsafe { Group::cells::<B>(pointer) };
            for index in 0..group.extent {
                let entry = unsafe { &(*cells.add(index)).native };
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
        for index in (0..group.extent).rev() {
            if left == 0 {
                break;
            }
            let entry =
                unsafe { ptr::NonNull::<Entry<T, I, G>>::new_unchecked(cells.add(index).cast()) };
            if unsafe { entry.as_ref() }.is_free() {
                unsafe { Entry::return_free(entry, group) };
                left -= 1;
            }
        }
        Some(Slots {
            group: pointer,
            owner: marker::PhantomData,
        })
    }

    pub(super) fn publish<B>(
        &self,
        dir: &mut Vec<ptr::NonNull<Entry<T, I, G>>>,
        owned: Allocation<T, I, G>,
    ) -> Slots<'_, T, I, G> {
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
            for index in 0..extent {
                dir.as_mut_ptr()
                    .add(len + index)
                    .write(ptr::NonNull::new_unchecked(cells.add(index).cast()));
            }
            dir.set_len(len + extent);
        }
        Slots {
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
