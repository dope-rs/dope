//! Reply attachment admission.

use crate::reply::layout;
use crate::reply::store::LaneIndex;
use crate::reply::usage;
use core::mem;
use core::num::NonZero;
use o3::depot::{capacity, queue::pool::fair::credit};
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
        lane: LaneIndex,
        cause: fair::Cause<usize, 2>,
    },
}

impl From<credit::Oversized> for Error {
    fn from(error: credit::Oversized) -> Self {
        Self::Oversized {
            requested: error.requested,
            capacity: layout::Entries::new(error.capacity),
        }
    }
}

impl From<credit::Denied> for Error {
    fn from(error: credit::Denied) -> Self {
        let (lane, error) = match error {
            credit::Denied::IdentityExhausted => return Self::IdentityExhausted,
            credit::Denied::Full { len, capacity } => {
                return Self::Full {
                    len,
                    capacity: layout::Entries::new(capacity),
                };
            }
            credit::Denied::Capacity { lane, cause } => (lane, cause),
        };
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
        Self::Capacity {
            lane: lane.into(),
            cause,
        }
    }
}

const _: [(); mem::size_of::<Error>()] = [(); 5 * mem::size_of::<usize>()];
