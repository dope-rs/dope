use std::{
    alloc::{GlobalAlloc, Layout, System},
    array,
    num::NonZero,
    ptr,
};

use crate::alloc::{COUNTS, Events, Observe, REFUSED, REMAINING, Tracker};

trait Account {
    fn grant(address: NonZero<usize>, layout: Layout);
    fn free(address: usize, bytes: usize);
}

impl<E: Events> Account for E {
    fn grant(address: NonZero<usize>, layout: Layout) {
        <()>::grant(address, layout);
        E::granted(address, layout.size(), layout.align());
    }

    fn free(address: usize, bytes: usize) {
        E::release(address, bytes);
        <()>::free(address, bytes);
    }
}

impl Account for () {
    fn grant(_: NonZero<usize>, layout: Layout) {
        record([1, layout.size(), 0, 0]);
    }

    fn free(_: usize, bytes: usize) {
        record([0, 0, 1, bytes]);
    }
}

fn is_allowed<O: Observe>(bytes: usize, align: usize, old: Option<NonZero<usize>>) -> bool {
    O::can_allocate(bytes, align, old)
        && REMAINING.with(|left| match left.get() {
            None => true,
            Some(0) => {
                left.set(None);
                REFUSED.with(|hit| hit.set(true));
                false
            }
            Some(count) => {
                left.set(Some(count - 1));
                true
            }
        })
}

fn allocated<E: Account>(pointer: *mut u8, layout: Layout) -> *mut u8 {
    if let Some(address) = NonZero::new(pointer.addr()) {
        E::grant(address, layout);
    }
    pointer
}

fn record(delta: [usize; 4]) {
    COUNTS.with(|counts| {
        let previous = counts.get();
        counts.set(array::from_fn(|index| {
            previous[index].wrapping_add(delta[index])
        }));
    });
}

// SAFETY: every admitted allocation and release preserves System's exact layout and pointer.
unsafe impl<O: Observe> GlobalAlloc for Tracker<O>
where
    O::Events: Account,
{
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !is_allowed::<O>(layout.size(), layout.align(), None) {
            return ptr::null_mut();
        }
        allocated::<O::Events>(unsafe { System.alloc(layout) }, layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if !is_allowed::<O>(layout.size(), layout.align(), None) {
            return ptr::null_mut();
        }
        allocated::<O::Events>(unsafe { System.alloc_zeroed(layout) }, layout)
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        O::Events::free(pointer.addr(), layout.size());
        unsafe { System.dealloc(pointer, layout) };
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, bytes: usize) -> *mut u8 {
        if !is_allowed::<O>(bytes, layout.align(), NonZero::new(pointer.addr())) {
            return ptr::null_mut();
        }
        let current = unsafe { System.realloc(pointer, layout, bytes) };
        if !current.is_null() {
            record([1, bytes, 1, layout.size()]);
        }
        current
    }
}
