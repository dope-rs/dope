//! Thread-local observations of runtime transactions and injected allocation failure.

use std::{array, cell::Cell, marker::PhantomData, num::NonZero};

use o3::base::marker::ThreadBound;

mod ffi;

thread_local! {
    static REMAINING: Cell<Option<usize>> = const { Cell::new(None) };
    static REFUSED: Cell<bool> = const { Cell::new(false) };
    static COUNTS: Cell<[usize; 4]> = const { Cell::new([0; 4]) };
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

pub trait Observe {
    type Events;

    extern "C" fn can_allocate(bytes: usize, align: usize, old: Option<NonZero<usize>>) -> bool;
}

impl Observe for () {
    type Events = ();

    extern "C" fn can_allocate(_: usize, _: usize, _: Option<NonZero<usize>>) -> bool {
        true
    }
}

pub trait Events {
    extern "C" fn granted(address: NonZero<usize>, bytes: usize, align: usize);
    extern "C" fn release(address: usize, bytes: usize);
}

/// System allocation with observation confined to the calling test thread.
#[derive(Default)]
pub struct Tracker<O = ()>(PhantomData<fn() -> O>);

impl Tracker {
    pub const fn new() -> Self {
        Self(PhantomData)
    }

    pub const fn observing<O: Observe>() -> Tracker<O> {
        Tracker(PhantomData)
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

    #[track_caller]
    pub fn no_alloc<T>(run: impl FnOnce() -> T) -> T {
        let (output, usage) = Self::usage(run);
        assert_eq!(usage, (0, 0));
        output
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

    /// Refuses the next allocation after `allows` admitted ones while the guard lives.
    pub fn refuse(allows: usize) -> Refusal {
        let prior = REMAINING.with(|left| left.replace(Some(allows)));
        REFUSED.with(|hit| hit.set(false));
        Refusal {
            prior,
            _bound: ThreadBound::NEW,
        }
    }
}

/// One scoped allocation refusal on its owning thread.
pub struct Refusal {
    prior: Option<usize>,
    _bound: ThreadBound,
}

impl Refusal {
    /// Reports and clears whether this guard's refusal was taken.
    pub fn is_taken(&self) -> bool {
        REFUSED.with(Cell::take)
    }
}

impl Drop for Refusal {
    fn drop(&mut self) {
        REMAINING.with(|left| left.set(self.prior));
        REFUSED.with(|hit| hit.set(false));
    }
}

fn difference(before: [usize; 4]) -> [usize; 4] {
    let after = COUNTS.with(Cell::get);
    array::from_fn(|index| after[index].wrapping_sub(before[index]))
}
