//! Reply attachment admission.

use core::{mem, num::NonZero};

use o3::{depot::capacity, mem::credit::fair};

use crate::reply::{LaneIndex, layout, usage};

/// Exact reason a reply owner could not attach to an arena lane.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum Error {
    IdentityExhausted,
    Payload(usage::Capacity),
    Oversized {
        requested: NonZero<usize>,
        capacity: layout::Entries,
    },
    Full {
        len: capacity::Count,
        capacity: layout::Entries,
    },
    Capacity {
        lane: LaneIndex,
        cause: fair::Cause<usize, 2>,
    },
}

const _: [(); mem::size_of::<Error>()] = [(); 5 * mem::size_of::<usize>()];
