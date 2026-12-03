use o3::{alloc::array, depot::capacity};
use std::{mem, num::NonZero, ops, ptr, slice};

/// Two inline values followed by one retained allocation at the path limit.
#[repr(C)]
pub(in crate::conn::output::control) struct Vec<T, const MAX: usize> {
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
pub(in crate::conn::output::control) struct Split<T, const MAX: usize> {
    pub(in crate::conn::output::control) values: Vec<T, MAX>,
    pub(in crate::conn::output::control) ready: capacity::Count,
}

impl<T, const MAX: usize> Vec<T, MAX> {
    pub(in crate::conn::output::control) const fn new() -> Self {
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

    pub(in crate::conn::output::control) fn try_grow(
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
    pub(in crate::conn::output::control) const fn new() -> Self {
        Self {
            values: Vec::new(),
            ready: capacity::Count::EMPTY,
        }
    }

    pub(in crate::conn::output::control) fn ready(&self) -> &[T] {
        unsafe { self.values.get_unchecked(..self.ready.get()) }
    }

    pub(in crate::conn::output::control) fn has_pending(&self) -> bool {
        self.ready.get() != self.values.len()
    }
}

impl<T, const MAX: usize> ops::Deref for Split<T, MAX> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.values
    }
}

pub(in crate::conn::output::control) mod raw;

const _: () = {
    assert!(mem::size_of::<State>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Vec<(), 64>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Vec<u64, 64>>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<Split<u64, 64>>() == 4 * mem::size_of::<usize>());
};
