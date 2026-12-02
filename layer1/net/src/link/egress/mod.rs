use dope_core::io::transfer;
use o3::{base::num::bounded, buffer::storage::Zero, mem::credit::fair};

mod charge;
mod config;
pub mod create;
pub mod data;
pub mod lane;
pub mod load;
mod resident;

pub use charge::Charge;
pub use config::Config;
pub use resident::Resident;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct WireBytes(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct ResidentSize(usize);

impl WireBytes {
    pub const ZERO: Self = Self(0);

    pub const fn get(self) -> usize {
        self.0
    }

    pub const fn new(bytes: usize) -> Self {
        Self(bytes)
    }

    pub fn try_total(self, prefix: transfer::Len) -> Result<Option<transfer::NonZero>, WireError> {
        let body = transfer::Len::try_new(self.0).map_err(WireError::Body)?;
        prefix
            .checked_add(body)
            .map(transfer::Len::nonzero)
            .map_err(WireError::Total)
    }
}

impl ResidentSize {
    pub const ZERO: Self = Self(0);

    pub const fn get(self) -> usize {
        self.0
    }

    pub const fn new(bytes: usize) -> Self {
        Self(bytes)
    }

    pub const fn is_excess(self, maximum: usize) -> bool {
        self.0 > maximum
    }
}

impl From<transfer::Len> for WireBytes {
    fn from(bytes: transfer::Len) -> Self {
        Self(bytes.into_raw())
    }
}

impl From<Resident> for ResidentSize {
    fn from(bytes: Resident) -> Self {
        Self(bytes.into_raw())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireError {
    Body(bounded::Overflow<{ transfer::MAX_BYTES as u32 }>),
    Total(bounded::Overflow<{ transfer::MAX_BYTES as u32 }>),
}

/// Non-empty wire and bounded resident geometry proved for queue mutation.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Geometry {
    wire: transfer::NonZero,
    resident: Resident,
}

impl Geometry {
    pub const fn new(wire: transfer::NonZero, resident: Resident) -> Self {
        Self { wire, resident }
    }

    pub const fn wire(self) -> transfer::NonZero {
        self.wire
    }

    pub const fn resident(self) -> Resident {
        self.resident
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    Excess {
        actual: transfer::Len,
        maximum: transfer::Len,
    },
}

const _: () = assert!(std::mem::size_of::<Invalid>() == 2 * std::mem::size_of::<u32>());

/// Exact metadata-entry credit independent of resident-byte credit.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[repr(transparent)]
pub struct Entries(u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deficit<T> {
    available: T,
    requested: T,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Overflow<T> {
    left: T,
    right: T,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResidentOut {
    actual: ResidentSize,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Shortage {
    Entries(Deficit<Entries>),
    Resident(Deficit<Resident>),
}

impl<T> Deficit<T> {
    const fn new(held: T, need: T) -> Self {
        Self {
            available: held,
            requested: need,
        }
    }

    pub const fn available(&self) -> &T {
        &self.available
    }

    pub const fn requested(&self) -> &T {
        &self.requested
    }
}

impl<T> Overflow<T> {
    const fn new(left: T, right: T) -> Self {
        Self { left, right }
    }

    pub const fn left(&self) -> &T {
        &self.left
    }

    pub const fn right(&self) -> &T {
        &self.right
    }
}

impl ResidentOut {
    const fn new(actual: usize) -> Self {
        Self {
            actual: ResidentSize::new(actual),
        }
    }

    pub const fn actual(self) -> ResidentSize {
        self.actual
    }
}

impl Entries {
    pub const fn new(entries: u32) -> Self {
        Self(entries)
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn raw(self) -> u32 {
        self.0
    }

    const fn floor(self, lanes: lane::LaneCount) -> Self {
        Self(self.0 / lanes.position().get())
    }

    pub const fn checked_sub(
        self,
        removed: Self,
    ) -> Result<Self, Deficit<Self>> {
        match self.0.checked_sub(removed.0) {
            Some(rest) => Ok(Self(rest)),
            None => Err(Deficit::new(self, removed)),
        }
    }
}

/// The live wait queue exhausted its serial domain. Existing waiters retain
/// their order; new serials become available when the waiting tree empties.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Tickets;

/// Exact reason an egress credit request was not admitted.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[must_use]
pub enum Admission {
    Tickets {
        lane: lane::Lane,
        cause: Tickets,
    },
    Busy {
        lane: lane::Lane,
        requested: Credit,
    },
    Queued {
        lane: lane::Lane,
        requested: Credit,
        demand: Credit,
    },
    Credit {
        lane: lane::Lane,
        requested: Credit,
        cause: fair::Cause<u32, 2>,
    },
    Storage {
        lane: lane::Lane,
        requested: Credit,
        available: Entries,
    },
}

/// Exact reason an immutable payload load was rejected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[must_use]
pub enum Rejection {
    Empty(Zero),
    Transfer(bounded::Overflow<{ transfer::MAX_BYTES as u32 }>),
    Resident(ResidentOut),
    LaneCapacity {
        charge: Charge,
    },
    BatchCapacity {
        requested: Charge,
        remaining: Credit,
        cause: Shortage,
    },
    Capacity {
        charge: Charge,
        cause: Admission,
    },
    Changed {
        expected: Charge,
        actual: Charge,
    },
    LaneUnavailable,
}

const _: () = {
    assert!(usize::BITS >= u32::BITS);
    assert!(std::mem::size_of::<Entries>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<ResidentOut>() == std::mem::size_of::<ResidentSize>());
};

const _: () = {
    assert!(size_of::<ResidentSize>() == size_of::<usize>());
    assert!(size_of::<Geometry>() == 2 * size_of::<u32>());
    assert!(size_of::<Option<Geometry>>() == size_of::<Geometry>());
};

/// One exact two-axis egress credit quantity.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(C)]
pub struct Credit {
    entries: Entries,
    resident: Resident,
}

impl Credit {
    pub const fn new(entries: Entries, resident: Resident) -> Self {
        Self { entries, resident }
    }

    pub const fn fixed<const ENTRIES: u32, const RESIDENT: u32>() -> Self {
        Self::new(Entries::new(ENTRIES), Resident::new(RESIDENT))
    }

    pub const fn entries(self) -> Entries {
        self.entries
    }

    pub const fn resident(self) -> Resident {
        self.resident
    }

    pub const fn floor(self, lanes: lane::LaneCount) -> Self {
        Self::new(self.entries.floor(lanes), self.resident.floor(lanes))
    }
}

const _: () = {
    assert!(std::mem::size_of::<Admission>() == 5 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Option<Admission>>() == std::mem::size_of::<Admission>());
};
