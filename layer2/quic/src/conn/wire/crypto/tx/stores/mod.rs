use crate::conn::{self, wire::crypto::tx};
use o3::depot::queue::{indexed::keyed, links};
use o3::{base::num::Generation, depot};
use std::{mem, num::NonZero};
pub(in crate::conn) mod table;

pub(super) struct Entry {
    pub(in crate::conn::wire::crypto::tx) epoch: conn::Epoch,
    pub(in crate::conn::wire::crypto::tx) record: tx::Crypto,
    pub(in crate::conn::wire::crypto::tx) carriers: u16,
    pub(in crate::conn::wire::crypto::tx) flight: keyed::Link<Key, Flight>,
    pub(in crate::conn::wire::crypto::tx) order_next: Option<Key>,
}

impl From<(links::Index, (conn::Epoch, tx::Crypto, u16))> for Entry {
    fn from(
        (index, (epoch, record, carriers)): (links::Index, (conn::Epoch, tx::Crypto, u16)),
    ) -> Self {
        Self {
            epoch,
            record,
            carriers,
            flight: keyed::Link::from(index),
            order_next: None,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(in crate::conn) struct Key(NonZero<u64>);

pub(super) enum Flight {}

impl Key {
    fn new(index: links::Index, epoch: Generation) -> Self {
        Self(NonZero::<u64>::from(index.position()) | (u64::from(epoch.get()) << 16))
    }

    fn index(self) -> u32 {
        u32::from((self.0.get() as u16) - 1)
    }

    fn slot(self) -> links::Index {
        links::Index::from(NonZero::<u32>::MIN.saturating_add(self.index()))
    }
}

// SAFETY: the compact key retains the original slot index and its generation.
unsafe impl depot::raw::Address for Key {
    fn index(self) -> usize {
        self.index() as usize
    }
}

pub(super) struct Acknowledged {
    pub(in crate::conn::wire::crypto::tx) epoch: conn::Epoch,
    pub(in crate::conn::wire::crypto::tx) reclaim: Option<u64>,
}

const _: () = {
    assert!(usize::BITS <= u64::BITS);
    assert!(mem::size_of::<Entry>() == 5 * mem::size_of::<usize>());
};
