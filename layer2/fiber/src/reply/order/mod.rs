//! Protocol ordering exposed by reply arenas.

use std::mem;
use crate::reply::arena::state::EntryKey;

mod depth;
pub use depth::Depth;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[repr(transparent)]
pub struct Cutoff(Option<EntryKey>);

impl Cutoff {
    pub const EMPTY: Self = Self(None);
    pub const fn is_empty(self) -> bool { self.0.is_none() }
    pub(in crate::reply) const fn new(end: Option<EntryKey>) -> Self { Self(end) }
    pub(in crate::reply) const fn key(self) -> Option<EntryKey> { self.0 }
}

const _: [(); mem::size_of::<Cutoff>()] = [(); mem::size_of::<u64>()];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum State { Linked, Detached }

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Front { Empty, Open, Denied, Detached }
