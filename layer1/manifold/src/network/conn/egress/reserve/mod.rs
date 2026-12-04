use crate::network::conn::egress::credit::Access as _;
use std::{mem, num::NonZero};

use dope_core::io::transfer;
use dope_net::link::egress::{self, Resident, data::position};
use o3::{base::cell::region, buffer::resident::bound};

use crate::network::conn::egress::{credit, metadata, metadata::pool::store::index::Index};

pub mod demand;
pub mod error;
pub mod exact;
mod geometry;

pub use geometry::Geometry;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u32)]
pub enum Entries {
    Zero,
    One,
    Two,
}

impl Entries {
    pub(crate) const fn into_credit(self) -> egress::Entries {
        egress::Entries::new(self as u32)
    }
}

const _: () = {
    assert!(mem::size_of::<Entries>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Capacity<1>>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Option<Capacity<1>>>() == mem::size_of::<Capacity<1>>());
};

#[derive(Clone, Copy)]
pub struct Prefix<const BYTES: usize>(());

impl<const BYTES: usize> Prefix<BYTES> {
    pub(crate) const fn new() -> Self {
        const { assert!(BYTES > 0 && BYTES <= transfer::MAX_BYTES) }
        Self(())
    }
}

impl<const BYTES: usize> Geometry for Prefix<BYTES> {
    const CHECK_LANE: bool = true;
    const ENTRIES: Entries = Entries::One;
    const PREFIX: Resident = Resident::new(BYTES as u32);

    fn resident(self) -> Resident {
        Resident::new(BYTES as u32)
    }
}

impl<const BYTES: usize> geometry::raw::Slots for Prefix<BYTES> {
    type Slots<'d> = Index<'d>;

    fn last<'d>(slots: &Self::Slots<'d>) -> Index<'d> {
        *slots
    }

    unsafe fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Self::Slots<'d>, egress::Entries> {
        queue
            .pool
            .store
            .take_one(token)
            .ok_or(egress::Entries::new(0))
    }

    unsafe fn rollback<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        first: Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) {
        queue.rollback_one(token, first, Resident::new(BYTES as u32));
    }

    unsafe fn prefix<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        first: Self::Slots<'d>,
        _: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Index<'d> {
        first
    }
}

impl<D: demand::Mode, const N: usize> From<&D> for Prefix<N> {
    fn from(_: &D) -> Self {
        Self::new()
    }
}

/// Compact queue-capacity proof for one bounded body and copied prefix.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Capacity<const PREFIX: usize>(NonZero<u32>);

impl<const PREFIX: usize> Capacity<PREFIX> {
    const fn from_valid(body: u32) -> Self {
        // SAFETY: Proof admits body only when PREFIX + body <= MAX_BYTES,
        // whose bound is strictly below u32::MAX.
        Self(unsafe { NonZero::<u32>::new_unchecked(body + 1) })
    }

    pub(crate) const fn body(self) -> u32 {
        self.0.get() - 1
    }
}

impl<const BYTES: usize> Geometry for Capacity<BYTES> {
    const CHECK_LANE: bool = false;
    const ENTRIES: Entries = Entries::Two;
    const PREFIX: Resident = Resident::new(BYTES as u32);

    fn resident(self) -> Resident {
        Resident::new(BYTES as u32 + self.body())
    }
}

impl<const BYTES: usize> geometry::raw::Slots for Capacity<BYTES> {
    type Slots<'d> = (Index<'d>, Index<'d>, Self);

    fn last<'d>(slots: &Self::Slots<'d>) -> Index<'d> {
        slots.1
    }

    unsafe fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Self::Slots<'d>, egress::Entries> {
        let (first, second) = queue.pool.store.take_pair(token)?;
        Ok((first, second, self))
    }

    unsafe fn rollback<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        (first, second, capacity): Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) {
        queue.pool.store.recycle(token, second);
        queue.pool.store.recycle(token, first);
        let lane = credit::Lane::new(queue);
        credit::Ready::refund(
            token,
            lane,
            lane.account(),
            credit::Amount::new(egress::Entries::new(2), capacity.resident()),
        );
    }

    unsafe fn prefix<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        (first, second, capacity): Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Index<'d> {
        queue.rollback_one(token, second, Resident::new(capacity.body()));
        first
    }
}

impl<G: bound::Bound, const N: usize> TryFrom<&demand::Guaranteed<G, N>> for Capacity<N> {
    type Error = ();

    fn try_from(mode: &demand::Guaranteed<G, N>) -> Result<Self, Self::Error> {
        match mode.bounds() {
            Some((_, capacity)) => Ok(capacity),
            None => Err(()),
        }
    }
}
