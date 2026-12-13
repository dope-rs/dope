use std::{
    mem::{self, MaybeUninit},
    task::{Poll, ready},
};

use dope_core::{driver::schedule::ready, io::transfer};
use dope_net::link::egress::{self, Resident};
use o3::{base::cell::region, buffer::resident::bound, depot::arena::linked::row};

use crate::network::conn::egress::{credit, metadata};

pub mod demand;
pub mod error;
pub mod exact;
mod geometry;

pub use geometry::Geometry;
use geometry::sealed;
pub(in crate::network) use geometry::sealed::Slots;

type Lane<'q, 'd, T, K, D> = metadata::Queue<'q, 'd, T, K, credit::Ready<'d>, D>;
type Book<'d> = <credit::Ready<'d> as credit::Access<'d>>::Book;
type One<'q, 'd, T, K, D> = row::One<'q, 'd, T, MaybeUninit<K>, transfer::NonZero, Book<'d>, D>;
type Pair<'q, 'd, T, K, D> = row::Pair<'q, 'd, T, MaybeUninit<K>, transfer::NonZero, Book<'d>, D>;

fn admit<'d, T, K: Copy, D: demand::Mode, S>(
    queue: Lane<'_, 'd, T, K, D>,
    amount: [u32; 2],
    result: Poll<Result<S, row::Failure>>,
) -> Poll<Result<S, error::Full>> {
    let failure = match ready!(result) {
        Ok(slots) => return Poll::Ready(Ok(slots)),
        Err(cause) => cause,
    };
    let lane = queue.lane();
    let cause = match failure {
        row::Failure::Tickets(_) => egress::Admission::Tickets {
            lane,
            cause: egress::Tickets,
        },
        row::Failure::Storage(free) => egress::Admission::Storage {
            lane,
            requested: credit::balance(amount),
            available: egress::Entries::new(free),
        },
    };
    Poll::Ready(Err(error::Full::Admission(cause)))
}

const _: () = {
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
    const PREFIX: Resident = Resident::new(BYTES as u32);

    fn resident(self) -> Resident {
        Resident::new(BYTES as u32)
    }
}

impl<const BYTES: usize> sealed::Slots for Prefix<BYTES> {
    type Slots<'q, 'd: 'q, T: 'q, K: Copy + 'q, D: demand::Mode + 'q> = One<'q, 'd, T, K, D>;

    fn poll<'q, 'd, T, K: Copy, D: demand::Mode>(
        self,
        queue: Lane<'q, 'd, T, K, D>,
        cells: &mut region::Cells<region::Identity<'d>>,
        target: ready::Target<'d>,
    ) -> Poll<Result<Self::Slots<'q, 'd, T, K, D>, error::Full>> {
        let amount = [1, BYTES as u32];
        if !queue.row.account().fits(amount) {
            return Poll::Ready(Err(error::Full::Lane(credit::balance(amount))));
        }
        admit(
            queue,
            amount,
            queue.row.poll_one(cells, BYTES as u32, target.key()),
        )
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
pub struct Capacity<const PREFIX: usize>(row::Charge<PREFIX>);

impl<const PREFIX: usize> Capacity<PREFIX> {
    const fn for_bound<G: bound::Bound>() -> Option<(Self, G::Finite)> {
        let prefix = transfer::NonZero::fixed_size::<PREFIX>();
        let bound::Limit::AtMost(body, proof) = G::LIMIT else {
            return None;
        };
        if body > transfer::MAX_BYTES - prefix.widen().get() {
            return None;
        }
        match row::Charge::try_new(body) {
            Some(charge) => Some((Self(charge), proof)),
            None => None,
        }
    }
}

impl<const BYTES: usize> Geometry for Capacity<BYTES> {
    const PREFIX: Resident = Resident::new(BYTES as u32);

    fn resident(self) -> Resident {
        Resident::new(self.0.total().get())
    }
}

impl<const BYTES: usize> sealed::Slots for Capacity<BYTES> {
    type Slots<'q, 'd: 'q, T: 'q, K: Copy + 'q, D: demand::Mode + 'q> = Pair<'q, 'd, T, K, D>;

    fn poll<'q, 'd, T, K: Copy, D: demand::Mode>(
        self,
        queue: Lane<'q, 'd, T, K, D>,
        cells: &mut region::Cells<region::Identity<'d>>,
        target: ready::Target<'d>,
    ) -> Poll<Result<Self::Slots<'q, 'd, T, K, D>, error::Full>> {
        admit(
            queue,
            [2, self.0.total().get()],
            queue.row.poll_pair(cells, self.0, target.key()),
        )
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
