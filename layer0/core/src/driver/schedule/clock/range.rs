use std::time;

use crate::driver::schedule::clock::Origin;

/// Exact future deadline that exceeds the platform monotonic range.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct Range<D = time::Duration> {
    origin: Origin,
    duration: D,
}

impl<D: Copy> Range<D> {
    pub(super) const fn new(origin: Origin, duration: D) -> Self {
        Self { origin, duration }
    }

    pub const fn duration(self) -> D {
        self.duration
    }

    pub const fn origin(self) -> time::Instant {
        self.origin.0
    }
}

const _: () = {
    use std::mem;

    use o3::base::time::Positive;

    assert!(mem::size_of::<Range<Positive>>() == mem::size_of::<Range>());
    assert!(mem::align_of::<Range<Positive>>() == mem::align_of::<Range>());
    assert!(!mem::needs_drop::<Range<Positive>>());
};
