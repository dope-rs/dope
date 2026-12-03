use crate::conn::output::control::probe::storage::{Split, Vec};
use o3::{alloc::array, depot::capacity};
use std::{mem, num::NonZero, ptr};

/// # Safety
/// next is this unchanged inline owner's admitted spill with its original length.
pub(in crate::conn::output::control) unsafe fn replace<T, const MAX: usize>(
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
pub(in crate::conn::output::control) unsafe fn push<T, const MAX: usize>(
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
pub(in crate::conn::output::control) unsafe fn remove<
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
