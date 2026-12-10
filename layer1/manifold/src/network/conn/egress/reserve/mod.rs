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
mod reserved;

pub use geometry::Geometry;
use geometry::sealed;
pub use reserved::Reserved;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u32)]
pub enum Entries {
    One = 1,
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

impl<const BYTES: usize> sealed::Slots for Prefix<BYTES> {
    type Slots<'d> = Reserved<Index<'d>>;

    fn last<'d>(slots: &Self::Slots<'d>) -> Index<'d> {
        slots.0
    }

    fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
        _: credit::Charged<'d>,
    ) -> Result<Self::Slots<'d>, egress::Entries> {
        queue
            .pool
            .store
            .take_one(token)
            .map(|slot| Reserved(slot.into_parts().0))
            .ok_or(egress::Entries::new(0))
    }

    fn rollback<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        Reserved(first): Self::Slots<'d>,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) {
        queue.rollback_one(token, first, Resident::new(BYTES as u32));
    }

    fn prefix<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        Reserved(first): Self::Slots<'d>,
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
    const fn for_bound<G: bound::Bound>() -> Option<(Self, G::Finite)> {
        let prefix = transfer::NonZero::fixed_size::<PREFIX>().into_nonzero();
        let bound::Limit::AtMost(body, proof) = G::LIMIT else {
            return None;
        };
        if body > transfer::MAX_BYTES - PREFIX {
            return None;
        }
        Some((Self(prefix.saturating_add(body as u32)), proof))
    }

    pub(crate) const fn body(self) -> u32 {
        self.0.get() - PREFIX as u32
    }
}

impl<const BYTES: usize> Geometry for Capacity<BYTES> {
    const CHECK_LANE: bool = false;
    const ENTRIES: Entries = Entries::Two;
    const PREFIX: Resident = Resident::new(BYTES as u32);

    fn resident(self) -> Resident {
        Resident::new(self.0.get())
    }
}

impl<const BYTES: usize> sealed::Slots for Capacity<BYTES> {
    type Slots<'d> = Reserved<(Index<'d>, Index<'d>, Self)>;

    fn last<'d>(slots: &Self::Slots<'d>) -> Index<'d> {
        slots.0.1
    }

    fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
        _: credit::Charged<'d>,
    ) -> Result<Self::Slots<'d>, egress::Entries> {
        let (first, second) = queue.pool.store.take_pair(token)?;
        Ok(Reserved((first, second, self)))
    }

    fn rollback<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        Reserved((first, second, capacity)): Self::Slots<'d>,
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

    fn prefix<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        Reserved((first, second, capacity)): Self::Slots<'d>,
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
        if mode.queued.is_some()
            && let Some((capacity, _)) = (const { Self::for_bound::<G>() })
        {
            return Ok(capacity);
        }
        Err(())
    }
}
