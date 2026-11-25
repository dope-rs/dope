use std::convert::Infallible;

use dope_core::io::transfer;

use dope_net::link::egress::Resident;
use crate::network::connection::egress::{credit, reserve::{Bounds, Entries, bounds::Shape, demand::Capacity, limit::Limit}};

/// Retained final-link geometry, including its inhabited reservation shapes.
pub trait Geometry: sealed::Geometry + 'static {}

/// One fixed-capacity prefix with no body reservation.
#[derive(Clone, Copy)]
pub struct Prefix<const BYTES: usize>(());

impl<const BYTES: usize> Prefix<BYTES> {
    pub(crate) const fn new() -> Self {
        const { assert!(BYTES > 0 && BYTES <= transfer::MAX_BYTES) }
        Self(())
    }
}

impl Geometry for Bounds {}
impl<const BYTES: usize> Geometry for Capacity<BYTES> {}
impl<const BYTES: usize> Geometry for Prefix<BYTES> {}

pub(in crate::network) mod sealed {
    use super::{Bounds, Limit, Resident, Shape};

    pub trait Geometry: Copy {
        const CHECK_LANE: bool;
        type Empty: Copy;
        type First: Copy;
        type Second: Copy;
        type Pair: Copy;

        fn bounds(self) -> Bounds;
        fn first(self) -> Limit;
        fn second(self) -> Limit;
        fn resident(self) -> Resident;
        fn shape(self) -> Result<Shape<Self::First, Self::Second, Self::Pair>, Self::Empty>;
    }
}

impl sealed::Geometry for Bounds {
    const CHECK_LANE: bool = true;
    type Empty = ();
    type First = ();
    type Second = ();
    type Pair = ();

    fn bounds(self) -> Bounds {
        self
    }

    fn first(self) -> Limit {
        self.first()
    }

    fn second(self) -> Limit {
        self.second()
    }

    fn resident(self) -> Resident {
        self.resident()
    }

    fn shape(self) -> Result<Shape, ()> {
        self.shape()
    }
}

impl<const BYTES: usize> sealed::Geometry for Capacity<BYTES> {
    const CHECK_LANE: bool = false;
    type Empty = Infallible;
    type First = Infallible;
    type Second = Infallible;
    type Pair = ();

    fn bounds(self) -> Bounds {
        Bounds::proven(self)
    }

    fn first(self) -> Limit {
        Bounds::proven(self).first()
    }

    fn second(self) -> Limit {
        Bounds::proven(self).second()
    }

    fn resident(self) -> Resident {
        Bounds::proven(self).resident()
    }

    fn shape(self) -> Result<Shape<Infallible, Infallible>, Infallible> {
        Ok(Shape::Pair(()))
    }
}

impl<const BYTES: usize> sealed::Geometry for Prefix<BYTES> {
    const CHECK_LANE: bool = true;
    type Empty = Infallible;
    type First = ();
    type Second = Infallible;
    type Pair = Infallible;

    fn bounds(self) -> Bounds {
        Bounds::one(self.first())
    }

    fn first(self) -> Limit {
        Limit::bounded::<BYTES>(Resident::new(BYTES as u32))
    }

    fn second(self) -> Limit {
        Limit::EMPTY
    }

    fn resident(self) -> Resident {
        Resident::new(BYTES as u32)
    }

    fn shape(self) -> Result<Shape<(), Infallible, Infallible>, Infallible> {
        Ok(Shape::First(()))
    }
}

pub(crate) fn queued<G: Geometry>(
    geometry: G,
    shape: Result<Shape<G::First, G::Second, G::Pair>, G::Empty>,
) -> credit::Queued {
    let entries = match shape {
        Err(_) => Entries::Zero,
        Ok(Shape::First(_) | Shape::Second(_)) => Entries::One,
        Ok(Shape::Pair(_)) => Entries::Two,
    };
    credit::Queued::new(entries, geometry.resident())
}

impl<D: super::demand::Mode, const N: usize> From<&D> for Prefix<N> {
    fn from(_: &D) -> Self { Self::new() }
}

impl<G: o3::buffer::resident::bound::Bound, const N: usize>
    TryFrom<&super::demand::Guaranteed<G, N>> for Capacity<N>
{
    type Error = ();

    fn try_from(mode: &super::demand::Guaranteed<G, N>) -> Result<Self, Self::Error> {
        match mode.bounds() {
            Some((_, capacity)) => Ok(capacity),
            None => Err(()),
        }
    }
}
