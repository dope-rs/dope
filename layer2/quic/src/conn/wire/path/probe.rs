use crate::conn;
use crate::conn::wire::path;
use o3::depot::capacity;
use std::num::NonZero;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    State {
        state: conn::State,
        data: [u8; 8],
    },
    Duplicate {
        data: [u8; 8],
    },
    Capacity {
        data: [u8; 8],
        reason: capacity::Reason,
    },
    Keys {
        data: [u8; 8],
        next: NonZero<u64>,
    },
}

pub(in crate::conn) enum Completion {
    Unmatched,
    Accepted {
        path: Option<path::Key>,
        expanded: bool,
    },
}
