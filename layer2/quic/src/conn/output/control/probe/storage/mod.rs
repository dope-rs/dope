use o3::{alloc::array, depot::capacity};
use std::{mem, num::NonZero, ops, ptr, slice};

/// Two inline values followed by one retained allocation at the path limit.
#[repr(C)]
pub(super) struct Vec<T, const MAX: usize> {
    storage: Cells<T>,
}

#[repr(C)]
union Cells<T> {
    inline: mem::ManuallyDrop<Inline<T>>,
    block: mem::ManuallyDrop<array::raw::Block<mem::MaybeUninit<T>, NonZero<u32>, capacity::Count>>,
}

#[repr(C)]
struct Inline<T> {
    state: State,
    entries: [mem::MaybeUninit<T>; 2],
}

#[repr(C)]
struct State {
    resident: Option<NonZero<u32>>,
    len: capacity::Count,
}

/// An initialized ready prefix followed by pending values.
pub(super) struct Split<T, const MAX: usize> {
    pub(super) values: Vec<T, MAX>,
    pub(super) ready: capacity::Count,
}

impl<T, const MAX: usize> Vec<T, MAX> {
    pub(super) const fn new() -> Self {
        const { assert!(MAX <= u32::MAX as usize) };
        Self {
            storage: Cells {
                inline: mem::ManuallyDrop::new(Inline {
                    state: State {
                        resident: None,
                        len: capacity::Count::EMPTY,
                    },
                    entries: [const { mem::MaybeUninit::uninit() }; 2],
                }),
            },
        }
    }

    pub(super) fn try_grow(
        &self,
        request: usize,
    ) -> Result<
        Option<array::raw::Block<mem::MaybeUninit<T>, NonZero<u32>, capacity::Count>>,
        capacity::Reason,
    > {
        let len = self.state().len;
        let target = len
            .get()
            .checked_add(request)
            .ok_or(capacity::Reason::Full)?;
        if target > MAX {
            return Err(capacity::Reason::Full);
        }
        let capacity = match self.state().resident {
            Some(capacity) => capacity.get() as usize,
            None => 2,
        };
        if target <= capacity {
            Ok(None)
        } else {
            let capacity = NonZero::<u32>::MIN.saturating_add(MAX as u32 - 1);
            array::raw::Block::try_new(capacity, len)
                .map(Some)
                .map_err(capacity::Reason::Allocation)
        }
    }

    fn state(&self) -> &State {
        // SAFETY: both original storage arms retain this identical state prefix.
        unsafe { &*ptr::from_ref(&self.storage).cast::<State>() }
    }

    fn parts_mut(&mut self) -> (&mut capacity::Count, &mut [mem::MaybeUninit<T>]) {
        if self.state().resident.is_some() {
            unsafe { (&mut *self.storage.block).parts_mut() }
        } else {
            let inline = unsafe { &mut *self.storage.inline };
            (&mut inline.state.len, &mut inline.entries)
        }
    }
}

impl<T, const MAX: usize> ops::Deref for Vec<T, MAX> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        let entries = if self.state().resident.is_some() {
            unsafe { self.storage.block.as_ptr() }
        } else {
            unsafe { self.storage.inline.entries.as_ptr() }
        };
        // SAFETY: the original owner retains exactly this initialized prefix.
        unsafe { slice::from_raw_parts(entries.cast(), self.state().len.get()) }
    }
}

impl<T, const MAX: usize> ops::DerefMut for Vec<T, MAX> {
    fn deref_mut(&mut self) -> &mut [T] {
        let (len, entries) = self.parts_mut();
        unsafe { slice::from_raw_parts_mut(entries.as_mut_ptr().cast(), len.get()) }
    }
}

impl<T, const MAX: usize> Drop for Vec<T, MAX> {
    fn drop(&mut self) {
        let (len, entries) = self.parts_mut();
        while len.raw() != 0 {
            let index = len.raw() - 1;
            *len = capacity::Count::new(index);
            unsafe { entries.get_unchecked_mut(index as usize).assume_init_drop() };
        }
        if self.state().resident.is_some() {
            unsafe { mem::ManuallyDrop::drop(&mut self.storage.block) };
        }
    }
}

impl<T, const MAX: usize> Split<T, MAX> {
    pub(super) const fn new() -> Self {
        Self {
            values: Vec::new(),
            ready: capacity::Count::EMPTY,
        }
    }

    pub(super) fn ready(&self) -> &[T] {
        unsafe { self.values.get_unchecked(..self.ready.get()) }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.ready.get() != self.values.len()
    }
}

impl<T, const MAX: usize> ops::Deref for Split<T, MAX> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.values
    }
}

pub(super) mod raw {
    #![allow(unsafe_code)]

    use super::{NonZero, Split, Vec, array, capacity, mem, ptr};

    /// # Safety
    /// next is this unchanged inline owner's admitted spill with its original length.
    pub(in crate::conn::output::control::probe) unsafe fn replace<T, const MAX: usize>(
        values: &mut Vec<T, MAX>,
        mut next: array::raw::Block<mem::MaybeUninit<T>, NonZero<u32>, capacity::Count>,
    ) {
        let source = &values[..];
        if !source.is_empty() && mem::size_of::<T>() != 0 {
            unsafe {
                ptr::copy_nonoverlapping(source.as_ptr(), next.as_mut_ptr().cast(), source.len())
            };
        }
        values.storage.block = mem::ManuallyDrop::new(next);
    }

    /// # Safety
    /// This unchanged owner retains one initialized-prefix vacancy below MAX.
    pub(in crate::conn::output::control::probe) unsafe fn push<T, const MAX: usize>(
        values: &mut Vec<T, MAX>,
        value: T,
    ) {
        let (len, entries) = values.parts_mut();
        let index = len.raw();
        unsafe { entries.get_unchecked_mut(index as usize).write(value) };
        *len = capacity::Count::new(index + 1);
    }

    /// # Safety
    /// index is initialized here; READY additionally retains membership in its ready prefix.
    pub(in crate::conn::output::control::probe) unsafe fn remove<
        T: Copy,
        const MAX: usize,
        const READY: bool,
    >(
        owner: &mut Split<T, MAX>,
        index: usize,
    ) {
        let (len, entries) = owner.values.parts_mut();
        let last = len.raw() - 1;
        let entries = entries.as_mut_ptr();
        let hole = if READY || index < owner.ready.get() {
            let ready = owner.ready.raw() - 1;
            owner.ready = capacity::Count::new(ready);
            if index != ready as usize {
                unsafe { ptr::copy(entries.add(ready as usize), entries.add(index), 1) };
            }
            ready as usize
        } else {
            index
        };
        if hole != last as usize {
            unsafe { ptr::copy(entries.add(last as usize), entries.add(hole), 1) };
        }
        *len = capacity::Count::new(last);
    }
}

const _: () = {
    assert!(mem::size_of::<State>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Vec<(), 64>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Vec<u64, 64>>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<Split<u64, 64>>() == 4 * mem::size_of::<usize>());
};
