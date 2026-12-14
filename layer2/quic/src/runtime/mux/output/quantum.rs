use std::{mem, num::NonZero};

use crate::conn;
use crate::runtime::mux;

#[repr(transparent)]
pub(in crate::runtime) struct Quantum(usize);

pub(in crate::runtime) struct Reservation<'a> {
    quota: &'a mut Quantum,
    next: NonZero<usize>,
}

impl Quantum {
    pub(in crate::runtime) const fn new() -> Self {
        Self(0)
    }

    pub(in crate::runtime) const fn packets(&self) -> usize {
        self.0
    }

    pub(in crate::runtime) fn try_reserve(
        &mut self,
        packets: NonZero<usize>,
    ) -> Option<Reservation<'_>> {
        let limit = if self.0 == 0 {
            conn::MAX_BATCH_PACKETS
        } else {
            mux::FLUSH_PACKET_QUANTUM
        };
        let next = packets.saturating_add(self.0);
        (next.get() <= limit).then_some(Reservation { quota: self, next })
    }

    pub(in crate::runtime) const fn is_exhausted(&self) -> bool {
        self.0 >= mux::FLUSH_PACKET_QUANTUM
    }
}

impl<'a> Reservation<'a> {
    pub(in crate::runtime) fn commit(self) -> &'a Quantum {
        self.quota.0 = self.next.get();
        self.quota
    }
}

const _: () = {
    assert!(mem::size_of::<Quantum>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Reservation<'_>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Reservation<'_>>>() == mem::size_of::<Reservation<'_>>());
};
