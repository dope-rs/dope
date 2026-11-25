use dope_core::io::transfer;

use crate::network::connection::egress::{NonEmpty, reserve::{Bounds, exact, limit}};

/// Exact reason requested final-link geometry cannot be represented or admitted.
#[derive(Debug)]
pub enum Full {
    Limit { part: Part, cause: limit::Error },
    Pair(Pair),
    Lane(Lane),
    Admission(dope_net::link::egress::Admission),
    Reserve(exact::Failure),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Part {
    One,
    First,
    Second,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mismatch {
    First(limit::Mismatch),
    Second(limit::Mismatch),
    UnexpectedSecond {
        wire: transfer::NonZero,
        resident: dope_net::link::egress::Resident,
    },
}

/// Exact resident bounds whose sum is not representable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Pair {
    cause: dope_net::link::egress::Overflow<dope_net::link::egress::Resident>,
}

impl Pair {
    pub(super) const fn new(cause: dope_net::link::egress::Overflow<dope_net::link::egress::Resident>) -> Self {
        Self { cause }
    }

    pub const fn first(self) -> dope_net::link::egress::Resident {
        *self.cause.left()
    }

    pub const fn second(self) -> dope_net::link::egress::Resident {
        *self.cause.right()
    }

    pub const fn maximum() -> dope_net::link::egress::Resident {
        dope_net::link::egress::Resident::new(u32::MAX)
    }
}

/// Exact bounds that cannot fit their owning final-link lane.
#[derive(Clone, Copy, Debug)]
pub struct Lane {
    bounds: Bounds,
}

impl Lane {
    pub(crate) const fn new(bounds: Bounds) -> Self {
        Self { bounds }
    }

    pub const fn bounds(self) -> Bounds {
        self.bounds
    }
}

/// A payload recovered with its exact capacity admission failure.
pub struct Capacity<B> {
    pub load: NonEmpty<B>,
    pub cause: dope_net::link::egress::Admission,
}

impl<B> Capacity<B> {
    pub fn into_parts(self) -> (NonEmpty<B>, dope_net::link::egress::Admission) {
        (self.load, self.cause)
    }
}

/// Exact reason a multi-value publication was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    Changed(Mismatch),
    Invalid { part: Part, reason: dope_net::link::egress::load::Error },
}

const _: () = {
    assert!(std::mem::size_of::<Pair>() == 2 * std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Lane>() == std::mem::size_of::<Bounds>());
};
