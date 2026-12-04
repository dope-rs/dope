//! Thread-local observations of runtime transactions and injected allocation failure.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    array,
    cell::Cell,
    ptr,
};

use o3::{alloc::Exhausted, base::marker::ThreadBound};

thread_local! {
    static COUNTS: Cell<[usize; 4]> = const { Cell::new([0; 4]) };
    static REMAINING: Cell<Option<usize>> = const { Cell::new(None) };
}

#[derive(Debug, Default, PartialEq)]
pub struct Activity {
    pub allocations: usize,
    pub allocated_bytes: usize,
    pub deallocations: usize,
    pub deallocated_bytes: usize,
}

impl From<[usize; 4]> for Activity {
    fn from([made, bytes, freed, released]: [usize; 4]) -> Self {
        Self {
            allocations: made,
            allocated_bytes: bytes,
            deallocations: freed,
            deallocated_bytes: released,
        }
    }
}

/// Keeps a transaction's measurement on its original thread across call scopes.
pub struct Measurement {
    before: ([usize; 4], ThreadBound),
}

impl Measurement {
    pub fn finish(self) -> Activity {
        difference(self.before.0).into()
    }
}

/// System allocation with observation confined to the calling test thread.
#[derive(Default)]
pub struct Tracker;

impl Tracker {
    pub const fn new() -> Self {
        Self
    }

    pub fn begin() -> Measurement {
        Measurement {
            before: (COUNTS.with(Cell::get), ThreadBound::NEW),
        }
    }

    pub fn measure<T>(run: impl FnOnce() -> T) -> (T, [usize; 4]) {
        let before = COUNTS.with(Cell::get);
        let output = run();
        (output, difference(before))
    }

    pub fn activity<T>(run: impl FnOnce() -> T) -> (T, Activity) {
        let (output, counts) = Self::measure(run);
        (output, counts.into())
    }

    pub fn usage<T>(run: impl FnOnce() -> T) -> (T, (usize, usize)) {
        let (output, counts) = Self::measure(run);
        (output, (counts[0], counts[1]))
    }

    pub fn count<T>(run: impl FnOnce() -> T) -> (T, usize) {
        let (output, counts) = Self::measure(run);
        (output, counts[0])
    }

    pub fn counts<T>(run: impl FnOnce() -> T) -> (T, [usize; 2]) {
        let (output, counts) = Self::measure(run);
        (output, [counts[0], counts[2]])
    }

    pub fn during(run: impl FnOnce()) -> (usize, usize) {
        Self::usage(run).1
    }

    /// Rejects one allocation attempt, then permits cleanup and subsequent work.
    pub fn fail_after<T>(allows: usize, run: impl FnOnce() -> T) -> T {
        let prior = REMAINING.with(|left| left.replace(Some(allows)));
        let output = run();
        REMAINING.with(|left| left.set(prior));
        output
    }
}

fn difference(before: [usize; 4]) -> [usize; 4] {
    let after = COUNTS.with(Cell::get);
    array::from_fn(|index| after[index].wrapping_sub(before[index]))
}

fn permit() -> Result<(), Exhausted> {
    REMAINING.with(|left| match left.get() {
        None => Ok(()),
        Some(0) => {
            left.set(None);
            Err(Exhausted)
        }
        Some(count) => {
            left.set(Some(count - 1));
            Ok(())
        }
    })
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
unsafe impl GlobalAlloc for Tracker {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if permit().is_err() {
            return ptr::null_mut();
        }
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            record([1, layout.size(), 0, 0]);
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if permit().is_err() {
            return ptr::null_mut();
        }
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            record([1, layout.size(), 0, 0]);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        record([0, 0, 1, layout.size()]);
        unsafe { System.dealloc(pointer, layout) };
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, bytes: usize) -> *mut u8 {
        if permit().is_err() {
            return ptr::null_mut();
        }
        let current = unsafe { System.realloc(pointer, layout, bytes) };
        if !current.is_null() {
            record([1, bytes, 1, layout.size()]);
        }
        current
    }
}
