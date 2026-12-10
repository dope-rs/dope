//! Logical reply-resource accounting and construction.

use crate::reply::order;
use crate::reply::usage::amount::Amount;
use o3::mem::credit::fair;
use std::mem;
use std::num::NonZero;
/// Logical bytes and parsed values retained by one reply value.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct Usage {
    bytes: Bytes,
    values: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Bytes(usize);

impl Bytes {
    pub const ZERO: Self = Self(0);
    pub const fn new(value: usize) -> Self {
        Self(value)
    }
    pub const fn get(self) -> usize {
        self.0
    }
    fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self(self.0.checked_add(other.0)?))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Counted {
    bytes: u32,
    values: NonZero<u32>,
}

impl Counted {
    pub const fn new(bytes: u32, values: NonZero<u32>) -> Self {
        Self { bytes, values }
    }

    pub const fn values(self) -> NonZero<u32> {
        self.values
    }
}

impl Usage {
    pub const ZERO: Self = Self {
        bytes: Bytes::ZERO,
        values: 0,
    };

    pub const fn new(bytes: Bytes, values: usize) -> Self {
        Self { bytes, values }
    }

    pub const fn bytes(self) -> Bytes {
        self.bytes
    }

    pub const fn values(self) -> usize {
        self.values
    }

    pub(in crate::reply) fn try_add(self, other: Self) -> Result<Self, Capacity> {
        let Some(bytes) = self.bytes.checked_add(other.bytes) else {
            return Err(Capacity::Arithmetic {
                resource: Resource::Bytes,
                current: self.bytes.get(),
                added: other.bytes.get(),
            });
        };
        let Some(values) = self.values.checked_add(other.values) else {
            return Err(Capacity::Arithmetic {
                resource: Resource::Values,
                current: self.values,
                added: other.values,
            });
        };
        Ok(Self { bytes, values })
    }
}

/// One independently limited reply resource.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Resource {
    Items,
    Values,
    Bytes,
}

/// The exact capacity condition that terminally rejected one reply insertion.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Capacity {
    Arithmetic {
        resource: Resource,
        current: usize,
        added: usize,
    },
    Limit {
        resource: Resource,
        current: usize,
        added: usize,
        limit: usize,
    },
    /// A collected reply cannot wait for these live shared credits.
    Unavailable(Backpressure),
}

/// The exact resource condition that temporarily denied an insertion.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct Backpressure {
    resource: Resource,
    required: usize,
    available: usize,
}

impl Backpressure {
    pub(in crate::reply) const fn new(resource: Resource, required: usize, avail: usize) -> Self {
        Self {
            resource,
            required,
            available: avail,
        }
    }

    pub const fn into_parts(self) -> (Resource, usize, usize) {
        (self.resource, self.required, self.available)
    }
}

const _: [(); mem::size_of::<Backpressure>()] = [(); 3 * mem::size_of::<usize>()];

/// Reports the logical resources retained by a reply value.
pub trait Footprint {
    type Amount: amount::Amount;

    fn footprint(&self) -> Self::Amount;
}

/// Every amount of this type retains at least one value credit.
pub trait ValueAmount: amount::Amount {}

impl ValueAmount for Bytes {}
impl ValueAmount for Counted {}

impl Footprint for () {
    type Amount = Usage;

    fn footprint(&self) -> Usage {
        Usage::ZERO
    }
}

pub(in crate::reply) mod amount;

impl Amount for Usage {
    const AXIS: usize = 0;

    fn usage(self) -> Usage {
        self
    }
}

impl Amount for Bytes {
    const AXIS: usize = 1;

    fn usage(self) -> Usage {
        Usage::new(self, 1)
    }
}

impl Amount for Counted {
    const AXIS: usize = 1;

    fn usage(self) -> Usage {
        Usage::new(Bytes::new(self.bytes as usize), self.values.get() as usize)
    }
}
pub enum InsertError<C> {
    Backpressure { value: C, cause: Backpressure },
    Capacity { value: C, cause: Capacity },
    Front { value: C, front: order::Front },
}

impl From<order::Front> for InsertError<()> {
    fn from(front: order::Front) -> Self {
        Self::Front { value: (), front }
    }
}

impl Acquire {
    pub(in crate::reply) fn insert<C>(self, value: C) -> InsertError<C> {
        match self {
            Self::Backpressure(cause) => InsertError::Backpressure { value, cause },
            Self::Capacity(cause) => InsertError::Capacity { value, cause },
        }
    }
}

#[derive(Debug)]
pub enum Acquire {
    Capacity(Capacity),
    Backpressure(Backpressure),
}

impl Acquire {
    pub(in crate::reply) fn new(cause: fair::Cause<usize, 3>) -> Self {
        match cause {
            fair::Cause::Overflow {
                axis,
                held,
                requested: added,
            } => Self::Capacity(Capacity::Arithmetic {
                resource: Self::resource(axis),
                current: held,
                added,
            }),
            fair::Cause::Exhausted {
                axis,
                required,
                available: free,
            } => Self::Backpressure(Backpressure::new(Self::resource(axis), required, free)),
        }
    }

    pub(in crate::reply) fn resource(axis: fair::Axis<3>) -> Resource {
        if axis == fair::Axis::<3>::ALL[0] {
            Resource::Items
        } else if axis == fair::Axis::<3>::ALL[1] {
            Resource::Values
        } else {
            Resource::Bytes
        }
    }
}
