use crate::ring;
use std::cell;

/// both queues of a ring as this worker sees them
///
/// ```compile_fail,E0599
/// use dope_sys::ring::{Plan, soft::Rows};
/// use std::sync::atomic::Ordering;
///
/// fn late(plan: &Plan) -> Option<u32> {
///     let (rows, queues) = Rows::open(plan).ok()?;
///     let [head, _, _] = queues.words();
///     drop(rows);
///     Some(head.word().load(Ordering::Relaxed))
/// }
/// ```
pub struct Queues {
    pub(super) entries: ring::raw::Plane<ring::raw::Cell, ring::raw::Give>,
    pub(super) returns: ring::raw::Plane<cell::Cell<ring::raw::Return>, ring::raw::Take>,
    pub(super) lent: u32,
}

impl Queues {
    pub const fn new(
        entries: ring::raw::Plane<ring::raw::Cell, ring::raw::Give>,
        returns: ring::raw::Plane<cell::Cell<ring::raw::Return>, ring::raw::Take>,
    ) -> Self {
        Self {
            entries,
            returns,
            lent: 0,
        }
    }
}
