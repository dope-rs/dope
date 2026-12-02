use std::{mem::size_of, num};

use crate::conn::wire::path::local::key;
use crate::{conn, conn::wire::path};
use o3::depot;

#[derive(Clone, Copy)]
pub(super) struct Index(u8);

impl Index {
    pub(super) fn iter() -> impl Iterator<Item = Self> {
        (0..conn::MAX_ACTIVE_CONNECTION_IDS as u8).map(Self)
    }

    pub(super) const fn from_key(key: path::LocalCidKey) -> Self {
        Self(key.slot() as u8)
    }

    pub(super) const fn get(self) -> usize {
        self.0 as usize
    }

    const fn bit(self) -> u8 {
        1 << self.0
    }

    pub(super) const fn key(self, epoch: u32) -> path::LocalCidKey {
        let raw = ((epoch as u64) << 32) | self.0 as u64;
        key::LocalCidKey(num::NonZero::<u64>::MIN.saturating_add(raw))
    }

    fn pop(mask: &mut u8) -> Option<Self> {
        if *mask == 0 {
            return None;
        }
        let index = mask.trailing_zeros() as u8;
        *mask &= *mask - 1;
        Some(Self(index))
    }
}

// SAFETY: every constructor retains a local slot in 0..MAX_ACTIVE_CONNECTION_IDS.
// Packed keys preserve that slot independently of their generation; reconstruction
// accepts only a position in the same fixed domain.
unsafe impl depot::raw::BitIndex<{ conn::MAX_ACTIVE_CONNECTION_IDS }> for Index {
    fn index(self) -> usize {
        self.0 as usize
    }

    unsafe fn from_index(index: usize) -> Self {
        Self(index as u8)
    }
}

#[repr(transparent)]
pub(super) struct Issued(Index);

impl Issued {
    pub(super) const fn new(index: Index) -> Self {
        Self(index)
    }

    pub(super) const fn index(&self) -> Index {
        self.0
    }

    const fn key(&self, epoch: u32) -> path::RouteKey {
        key::RouteKey(self.0.key(epoch))
    }
}

#[derive(Default)]
#[repr(transparent)]
pub(super) struct Issues(u8);

impl Issues {
    pub(super) fn insert(&mut self, issued: Issued) {
        self.0 |= issued.0.bit();
    }

    fn pop(&mut self) -> Option<Issued> {
        Index::pop(&mut self.0).map(Issued)
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.0 == 0
    }
}

#[derive(Default)]
pub(super) struct Pending {
    removals: u8,
}

impl Pending {
    pub(super) fn remove(&mut self, index: Index) {
        self.removals |= index.bit();
    }

    pub(super) const fn has_removal(&self, index: Index) -> bool {
        self.removals & index.bit() != 0
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.removals == 0
    }
}

pub(crate) mod raw;

const _: () = {
    assert!(conn::MAX_ACTIVE_CONNECTION_IDS <= u8::BITS as usize);
    assert!(size_of::<Index>() == 1);
    assert!(size_of::<Issued>() == 1);
    assert!(size_of::<Issues>() == 1);
    assert!(size_of::<Pending>() == 1);
};
