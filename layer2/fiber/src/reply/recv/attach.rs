//! Reply attachment admission.

use crate::reply;
use crate::reply::layout;
use crate::reply::usage;
use core::mem;
use core::num::NonZero;
use o3::depot::{arena::slab, capacity};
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

impl Error {
    pub(in crate::reply) fn full<T, Tag>(slots: &slab::Store<T, Tag>) -> Self {
        Self::Full {
            len: slots.len(),
            capacity: layout::Entries::new(slots.capacity()),
        }
    }

    pub(in crate::reply) fn entries(
        lane: reply::raw::LaneIndex,
        error: fair::Cause<usize>,
    ) -> Self {
        let cause = match error {
            fair::Cause::Overflow {
                held,
                requested: want,
                ..
            } => fair::Cause::Overflow {
                axis: fair::Axis::<2>::ALL[0],
                held,
                requested: want,
            },
            fair::Cause::Exhausted {
                required,
                available: free,
                ..
            } => fair::Cause::Exhausted {
                axis: fair::Axis::<2>::ALL[0],
                required,
                available: free,
            },
        };
        Self::Capacity { lane, cause }
    }
}

const _: [(); mem::size_of::<Error>()] = [(); 5 * mem::size_of::<usize>()];
