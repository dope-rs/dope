use o3::{alloc::array, depot::capacity};
use std::{mem, num::NonZero, ops, ptr, slice};

type Block<T> = array::raw::Block<mem::MaybeUninit<T>, NonZero<u32>, capacity::Count>;

#[repr(C)]
pub(super) union Cells<T: Copy> {
    inline: mem::ManuallyDrop<Inline<T>>,
    block: mem::ManuallyDrop<Block<T>>,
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

impl<T: Copy> Cells<T> {
    pub(super) const fn new() -> Self {
        Self {
            inline: mem::ManuallyDrop::new(Inline {
                state: State {
                    resident: None,
                    len: capacity::Count::EMPTY,
                },
                entries: [const { mem::MaybeUninit::uninit() }; 2],
            }),
        }
    }

    pub(super) fn try_spill<const MAX: usize>(
        &self,
        request: usize,
    ) -> Result<Option<Block<T>>, capacity::Reason> {
        let state = self.state();
        let len = state.len;
        if request > MAX - len.get() {
            return Err(capacity::Reason::Full);
        }
        if state.resident.is_some() || len.get() + request <= 2 {
            Ok(None)
        } else {
            let capacity = NonZero::<u32>::MIN.saturating_add(MAX as u32 - 1);
            array::raw::Block::try_new(capacity, len)
                .map(Some)
                .map_err(capacity::Reason::Allocation)
        }
    }

    /// # Safety
    /// The unchanged owner admitted exactly these additional entries.
    pub(super) unsafe fn append<U: Copy>(&mut self, spill: Option<Block<T>>, entries: &[U])
    where
        T: From<U>,
    {
        if let Some(mut block) = spill {
            let prefix = &self[..];
            unsafe {
                ptr::copy_nonoverlapping(prefix.as_ptr(), block.as_mut_ptr().cast(), prefix.len())
            };
            self.block = mem::ManuallyDrop::new(block);
        }
        let (len, slots) = self.parts_mut();
        let end = len.get() + entries.len();
        let vacant = unsafe { slots.get_unchecked_mut(len.get()..end) };
        for (slot, entry) in vacant.iter_mut().zip(entries) {
            slot.write(T::from(*entry));
        }
        *len = capacity::Count::new(end as u32);
    }

    fn state(&self) -> &State {
        // SAFETY: both original storage arms retain this identical state prefix.
        unsafe { &*ptr::from_ref(self).cast::<State>() }
    }

    pub(super) fn parts_mut(&mut self) -> (&mut capacity::Count, &mut [mem::MaybeUninit<T>]) {
        if self.state().resident.is_some() {
            unsafe { (*self.block).parts_mut() }
        } else {
            let inline = unsafe { &mut *self.inline };
            (&mut inline.state.len, &mut inline.entries)
        }
    }
}

impl<T: Copy> ops::Deref for Cells<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        let entries = if self.state().resident.is_some() {
            unsafe { self.block.as_ptr() }
        } else {
            unsafe { self.inline.entries.as_ptr() }
        };
        // SAFETY: the original owner retains exactly this initialized prefix.
        unsafe { slice::from_raw_parts(entries.cast(), self.state().len.get()) }
    }
}

impl<T: Copy> ops::DerefMut for Cells<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        let (len, entries) = self.parts_mut();
        unsafe { slice::from_raw_parts_mut(entries.as_mut_ptr().cast(), len.get()) }
    }
}

impl<T: Copy> Drop for Cells<T> {
    fn drop(&mut self) {
        if self.state().resident.is_some() {
            unsafe { mem::ManuallyDrop::drop(&mut self.block) };
        }
    }
}

const _: () = {
    assert!(mem::size_of::<State>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Cells<()>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Cells<u64>>() == 3 * mem::size_of::<usize>());
};
