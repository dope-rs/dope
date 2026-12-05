use crate::{
    conn::{self, wire::path::local},
    runtime::mux,
};
use o3::depot::{
    self,
    array::{self, Index},
    queue::links,
};
use std::{mem::size_of, num};

#[derive(Clone, Copy)]
pub(super) struct Ordinal(u8);

impl Ordinal {
    pub(super) fn iter() -> impl Iterator<Item = Self> {
        (0..conn::MAX_ACTIVE_CONNECTION_IDS as u8).map(Self)
    }

    pub(super) const fn from_key(key: local::Key) -> Self {
        Self(key.slot() as u8)
    }

    pub(super) const fn get(self) -> usize {
        self.0 as usize
    }

    pub(super) const fn bit(self) -> u8 {
        1 << self.0
    }

    pub(super) const fn key(self, epoch: u32) -> local::Key {
        let raw = ((epoch as u64) << 32) | self.0 as u64;
        local::Key(num::NonZero::<u64>::MIN.saturating_add(raw))
    }

    pub(crate) fn node(
        row: links::Index,
        ordinal: Index<{ conn::MAX_ACTIVE_CONNECTION_IDS + 1 }>,
    ) -> links::Index {
        const {
            assert!(mux::MAX_CONNECTIONS <= u16::MAX as usize + 1);
            assert!(conn::MAX_ACTIVE_CONNECTION_IDS < 16);
        }
        let value = ((row.get() << 4) | ordinal.index()) as u32;
        unsafe { <links::Index as depot::raw::Compact>::from_raw(value) }
    }

    pub(super) fn pop(mask: &mut u8) -> Option<Self> {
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
unsafe impl array::raw::BitIndex<{ conn::MAX_ACTIVE_CONNECTION_IDS }> for Ordinal {
    fn index(self) -> usize {
        self.0 as usize
    }

    unsafe fn from_index(index: usize) -> Self {
        Self(index as u8)
    }
}

const _: () = {
    assert!(conn::MAX_ACTIVE_CONNECTION_IDS <= u8::BITS as usize);
    assert!(size_of::<Ordinal>() == 1);
};
