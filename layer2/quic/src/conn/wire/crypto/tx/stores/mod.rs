use crate::conn::{self, wire::crypto::tx};
use o3::depot;
use o3::depot::queue::{indexed::keyed, links};
use std::{mem, num::NonZero};
use table::{Set, Slots};

mod phases;
pub(in crate::conn) mod table;

use phases::Phase;
pub(super) use phases::Status;

pub(super) struct Entry {
    pub(in crate::conn::wire::crypto::tx) epoch: conn::Epoch,
    pub(in crate::conn::wire::crypto::tx) record: tx::Crypto,
    pub(in crate::conn::wire::crypto::tx) status: Status,
    pub(in crate::conn::wire::crypto::tx) flight: keyed::Link<Key, Flight>,
    pub(in crate::conn::wire::crypto::tx) order_next: Option<Key>,
}

impl From<(links::Index, (conn::Epoch, tx::Crypto, Status))> for Entry {
    fn from(
        (index, (epoch, record, status)): (links::Index, (conn::Epoch, tx::Crypto, Status)),
    ) -> Self {
        Self {
            epoch,
            record,
            status,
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
    pub(in crate::conn::wire::crypto::tx::stores) fn from_parts(index: u16, epoch: u32) -> Self {
        let raw = (u64::from(epoch) << 16) | (u64::from(index) + 1);
        Self(NonZero::<u64>::MIN.saturating_add(raw - 1))
    }

    fn index(self) -> u32 {
        u32::from((self.0.get() as u16) - 1)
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
    assert!(mem::size_of::<Slots>() == 9 * mem::size_of::<usize>());
    assert!(mem::size_of::<Set>() == 18 * mem::size_of::<usize>());
};
