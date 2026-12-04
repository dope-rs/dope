//! Reply attachment admission.

use crate::reply;
use crate::reply::layout;
use crate::reply::usage;
use core::mem;
use core::num::NonZero;
use o3::depot::capacity;
use o3::mem::credit::fair;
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
        lane: reply::raw::LaneIndex,
        cause: fair::Cause<usize, 2>,
    },
}

const _: [(); mem::size_of::<Error>()] = [(); 5 * mem::size_of::<usize>()];
