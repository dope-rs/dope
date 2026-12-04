//! Protocol ordering exposed by reply arenas.

use crate::reply;
use std::mem;
pub mod raw;

mod depth;
pub use depth::Depth;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[repr(transparent)]
pub struct Cutoff(Option<reply::raw::EntryKey>);

impl Cutoff {
    pub const EMPTY: Self = Self(None);
    pub const fn is_empty(self) -> bool {
        self.0.is_none()
    }
    pub(in crate::reply) const fn new(end: Option<reply::raw::EntryKey>) -> Self {
        Self(end)
    }
    pub(in crate::reply) const fn key(self) -> Option<reply::raw::EntryKey> {
        self.0
    }
}

const _: [(); mem::size_of::<Cutoff>()] = [(); mem::size_of::<u64>()];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum State {
    Linked,
    Detached,
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Front {
    Empty,
    Open,
    Denied,
    Detached,
}
