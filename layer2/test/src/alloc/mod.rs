use o3::proof::region;
use std::{cell, num};

mod sealed;

pub use sealed::tracker::Tracker;

#[derive(Clone, Copy)]
pub(crate) enum Limit {
    Free,
    After(usize),
    Refused(num::NonZero<usize>),
}

thread_local! {
    static LIMIT: cell::Cell<Limit> = const { cell::Cell::new(Limit::Free) };
    static COUNTS: cell::Cell<Activity> = const { cell::Cell::new(Activity::NONE) };
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Activity {
    pub allocs: usize,
    pub bytes: usize,
    pub frees: usize,
    pub released: usize,
}

/// counts this thread's activity through `Tracker` only, so `zero()` passes without it
#[must_use = "finish it, or say that nothing was allocated"]
pub struct Span(Activity, region::Inborn);

/// make `Tracker` refuse one allocation on this thread after skipping `count` requests, unless dropped first
#[must_use = "the refusal ends with its guard"]
pub struct Refusal(region::Inborn);

impl Limit {
    pub(crate) fn is_over(bytes: usize) -> bool {
        let (next, over) = match (LIMIT.get(), num::NonZero::new(bytes)) {
            (Self::After(0), Some(bytes)) => (Self::Refused(bytes), true),
            (Self::After(count), Some(_)) => (Self::After(count - 1), false),
            (limit, _) => (limit, false),
        };
        LIMIT.set(next);
        over
    }
}

impl Activity {
    pub(crate) const NONE: Self = Self {
        allocs: 0,
        bytes: 0,
        frees: 0,
        released: 0,
    };

    pub(crate) fn record(self) {
        let prior = COUNTS.get();
        COUNTS.set(Self {
            allocs: prior.allocs.wrapping_add(self.allocs),
            bytes: prior.bytes.wrapping_add(self.bytes),
            frees: prior.frees.wrapping_add(self.frees),
            released: prior.released.wrapping_add(self.released),
        });
    }
}

impl Span {
    pub fn begin() -> Self {
        Self(COUNTS.get(), region::Inborn::NEW)
    }

    pub fn finish(self) -> Activity {
        let (before, after) = (self.0, COUNTS.get());
        Activity {
            allocs: after.allocs.wrapping_sub(before.allocs),
            bytes: after.bytes.wrapping_sub(before.bytes),
            frees: after.frees.wrapping_sub(before.frees),
            released: after.released.wrapping_sub(before.released),
        }
    }

    #[track_caller]
    pub fn zero(self) {
        let usage = self.finish();
        assert_eq!((usage.allocs, usage.bytes), (0, 0));
    }
}

impl Refusal {
    #[track_caller]
    pub fn after(count: usize) -> Self {
        let prior = LIMIT.replace(Limit::Free);
        assert!(matches!(prior, Limit::Free), "one refusal at a time");
        LIMIT.set(Limit::After(count));
        Self(region::Inborn::NEW)
    }

    pub fn take(&self) -> Option<num::NonZero<usize>> {
        match LIMIT.get() {
            Limit::Refused(bytes) => {
                LIMIT.set(Limit::Free);
                Some(bytes)
            }
            Limit::Free | Limit::After(_) => None,
        }
    }
}

impl Drop for Refusal {
    fn drop(&mut self) {
        LIMIT.set(Limit::Free);
    }
}
