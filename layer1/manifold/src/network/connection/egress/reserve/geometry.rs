use dope_core::io::transfer;
use dope_net::link::egress::Resident;
use o3::base::cell::region;

use crate::network::connection::egress::{
    credit, metadata,
    metadata::pool::store::index::Index,
    reserve::{
        Entries,
        demand::{self, Capacity},
    },
};
use dope_net::link::egress::data::position;

pub trait Geometry: raw::Geometry + 'static {}

#[derive(Clone, Copy)]
pub struct Prefix<const BYTES: usize>(());

impl<const BYTES: usize> Prefix<BYTES> {
    pub(crate) const fn new() -> Self {
        const { assert!(BYTES > 0 && BYTES <= transfer::MAX_BYTES) }
        Self(())
    }
}

impl<const BYTES: usize> Geometry for Capacity<BYTES> {}
impl<const BYTES: usize> Geometry for Prefix<BYTES> {}

pub(in crate::network) mod raw {
    use super::*;

    pub trait Geometry: Copy {
        const CHECK_LANE: bool;
        const ENTRIES: Entries;
        const PREFIX: Resident;
        type Slots<'d>;

        fn resident(self) -> Resident;

        /// # Safety
        /// Credit for these slots was charged once to this exact queue.
        /// This call consumes that admission; on Err the caller must refund it.
        unsafe fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
            self,
            queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
            token: &mut region::Token<region::Identity<'d>>,
        ) -> Result<Self::Slots<'d>, dope_net::link::egress::Entries>;

        /// # Safety
        /// These unpublished slots and credit are this queue's original reservation.
        /// Consume once; destroy initialized values before allowing their slots to be reused.
        unsafe fn rollback<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
            slots: Self::Slots<'d>,
            queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
            token: &mut region::Token<region::Identity<'d>>,
        );

        /// # Safety
        /// This is this queue's original reservation; its second payload is absent.
        /// Consume once; the returned first slot remains reserved to the caller.
        unsafe fn prefix<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
            slots: Self::Slots<'d>,
            queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
            token: &mut region::Token<region::Identity<'d>>,
        ) -> Index<'d>;
    }
}

impl<const BYTES: usize> raw::Geometry for Capacity<BYTES> {
    const CHECK_LANE: bool = false;
    const ENTRIES: Entries = Entries::Two;
    const PREFIX: Resident = Resident::new(BYTES as u32);
    type Slots<'d> = (Index<'d>, Index<'d>, Self);

    fn resident(self) -> Resident {
        Resident::new(BYTES as u32 + self.body())
    }

    unsafe fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Self::Slots<'d>, dope_net::link::egress::Entries> {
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
        queue.refund(
            token,
            credit::Amount::new(dope_net::link::egress::Entries::new(2), capacity.resident()),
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

impl<const BYTES: usize> raw::Geometry for Prefix<BYTES> {
    const CHECK_LANE: bool = true;
    const ENTRIES: Entries = Entries::One;
    const PREFIX: Resident = Resident::new(BYTES as u32);
    type Slots<'d> = Index<'d>;

    fn resident(self) -> Resident {
        Resident::new(BYTES as u32)
    }

    unsafe fn take<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>(
        self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<Self::Slots<'d>, dope_net::link::egress::Entries> {
        queue
            .pool
            .store
            .take_one(token)
            .ok_or(dope_net::link::egress::Entries::new(0))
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

pub(crate) fn queued<G: Geometry>(geometry: G) -> credit::Queued {
    credit::Queued::new(G::ENTRIES, geometry.resident())
}

impl<D: demand::Mode, const N: usize> From<&D> for Prefix<N> {
    fn from(_: &D) -> Self {
        Self::new()
    }
}

impl<G: o3::buffer::resident::bound::Bound, const N: usize> TryFrom<&demand::Guaranteed<G, N>>
    for Capacity<N>
{
    type Error = ();

    fn try_from(mode: &demand::Guaranteed<G, N>) -> Result<Self, Self::Error> {
        match mode.bounds() {
            Some((_, capacity)) => Ok(capacity),
            None => Err(()),
        }
    }
}
