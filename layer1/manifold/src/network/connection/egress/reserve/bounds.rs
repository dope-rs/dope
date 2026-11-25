use dope_net::link::egress::Resident;
use crate::network::connection::egress::reserve::{demand, error, limit};

#[derive(Clone, Copy)]
pub enum Shape<F = (), S = (), P = ()> {
    First(F),
    Second(S),
    Pair(P),
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u32)]
pub(crate) enum Entries {
    Zero,
    One,
    Two,
}

impl Entries {
    pub(crate) const fn into_credit(self) -> dope_net::link::egress::Entries {
        dope_net::link::egress::Entries::new(self as u32)
    }
}

/// Bounds for at most two ordered final-link entries.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    first: limit::Limit,
    second: limit::Limit,
    resident: Resident,
}

impl Bounds {
    pub(crate) const fn proven<const PREFIX: usize>(
        capacity: demand::Capacity<PREFIX>,
    ) -> Self {
        Self {
            first: limit::Limit::bounded::<PREFIX>(Resident::new(PREFIX as u32)),
            second: limit::Limit::open(Resident::new(capacity.body())),
            resident: Resident::new(PREFIX as u32 + capacity.body()),
        }
    }

    pub const fn one(first: limit::Limit) -> Self {
        let resident = first.resident();
        Self {
            first,
            second: limit::Limit::EMPTY,
            resident,
        }
    }

    pub fn pair(first: limit::Limit, second: limit::Limit) -> Result<Self, error::Pair> {
        let resident = first
            .resident()
            .checked_add(second.resident())
            .map_err(error::Pair::new)?;
        Ok(Self {
            first,
            second,
            resident,
        })
    }

    pub(super) const fn first(self) -> limit::Limit {
        self.first
    }

    pub(super) const fn second(self) -> limit::Limit {
        self.second
    }

    pub(super) const fn shape(self) -> Result<Shape, ()> {
        match (self.first.is_active(), self.second.is_active()) {
            (true, false) => Ok(Shape::First(())),
            (false, true) => Ok(Shape::Second(())),
            (true, true) => Ok(Shape::Pair(())),
            (false, false) => Err(()),
        }
    }

    pub(crate) const fn resident(self) -> Resident {
        self.resident
    }
}

const _: () = {
    assert!(std::mem::size_of::<Entries>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Bounds>() == 5 * std::mem::size_of::<u32>());
};
