use o3::alloc;

use crate::link::egress::lane;

/// Exact wait-table geometry rejected before retained egress allocation.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum WaitLayout {
    Product {
        lanes: lane::LaneCount,
        stride: usize,
    },
    Limit {
        lanes: lane::LaneCount,
        size: usize,
        maximum: usize,
    },
}

/// Failure to construct retained egress storage.

#[derive(Debug)]
pub enum Error {
    Wait(WaitLayout),
    Allocation(alloc::Error),
}
