//! Logical reply-resource accounting and construction.

use crate::reply::order;
use crate::reply::usage::amount::Amount;
use o3::depot::queue::pool::fair::credit::{self, Refusal};
use o3::mem::credit::fair;
use std::{mem::size_of, num::NonZero};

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
}

/// One independently limited reply resource.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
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
    const fn new(resource: Resource, required: usize, free: usize) -> Self {
        Self {
            resource,
            required,
            available: free,
        }
    }

    pub const fn into_parts(self) -> (Resource, usize, usize) {
        (self.resource, self.required, self.available)
    }
}

const _: [(); size_of::<Backpressure>()] = [(); 3 * size_of::<usize>()];

/// Reports the logical resources retained by a reply value.
pub trait Footprint {
    type Amount: amount::Amount;

    fn footprint(&self) -> Self::Amount;
}

/// Every amount of this type retains at least one value credit.
pub trait ValueAmount: amount::Amount<Packed: credit::Positive> {}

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
    type Packed = [usize; 2];

    fn packed(self) -> Self::Packed {
        [self.values, self.bytes.get()]
    }
}

impl Amount for Bytes {
    type Packed = fair::Bytes;

    fn packed(self) -> Self::Packed {
        fair::Bytes::new(self.0)
    }
}

impl Amount for Counted {
    type Packed = fair::Counted;

    fn packed(self) -> Self::Packed {
        fair::Counted::new(self.bytes, self.values)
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

impl From<Refusal> for Acquire {
    fn from(cause: Refusal) -> Self {
        match cause {
            Refusal::Arithmetic {
                axis,
                current,
                added,
            } => Self::Capacity(Capacity::Arithmetic {
                resource: axis.into(),
                current,
                added,
            }),
            Refusal::Limit {
                axis,
                current,
                added,
                limit,
            } => Self::Capacity(Capacity::Limit {
                resource: axis.into(),
                current,
                added,
                limit,
            }),
            Refusal::Backpressure {
                axis,
                required,
                available: free,
            } => Self::Backpressure(Backpressure::new(axis.into(), required, free)),
            Refusal::Credit(cause) => Self::Capacity(cause.into()),
        }
    }
}

impl From<fair::Cause<usize, 3>> for Capacity {
    fn from(cause: fair::Cause<usize, 3>) -> Self {
        match cause {
            fair::Cause::Overflow {
                axis,
                held: current,
                requested: added,
            } => Self::Arithmetic {
                resource: axis.into(),
                current,
                added,
            },
            fair::Cause::Exhausted {
                axis,
                required,
                available: free,
            } => Self::Unavailable(Backpressure::new(axis.into(), required, free)),
        }
    }
}

impl From<fair::Axis<3>> for Resource {
    fn from(axis: fair::Axis<3>) -> Self {
        if axis == fair::Axis::<3>::ALL[0] {
            Self::Items
        } else if axis == fair::Axis::<3>::ALL[1] {
            Self::Values
        } else {
            Self::Bytes
        }
    }
}
