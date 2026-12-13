//! Reply arena capacity and per-reply limits.

use crate::reply::usage;
use o3::depot::queue::pool::{self, fair, fair::credit};
use std::{array, mem, num::NonZero};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Capacity {
    lanes: Lanes,
    entries: Entries,
    data: Data,
    bytes: usage::Bytes,
    values: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Lanes(usize);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Entries(usize);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limit {
    data: Data,
    bytes: usage::Bytes,
    values: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Data(usize);

pub const MAXIMUM_ENTRIES: Entries = Entries(u32::MAX as usize / 2);
pub const MAXIMUM_DATA: Data = Data(u32::MAX as usize);

impl Data {
    pub const fn new(items: usize) -> Self {
        Self(items)
    }

    pub const fn get(self) -> usize {
        self.0
    }
}

impl Lanes {
    pub const fn new(lanes: usize) -> Self {
        Self(lanes)
    }

    pub const fn get(self) -> usize {
        self.0
    }
}

impl Entries {
    pub const fn new(entries: usize) -> Self {
        Self(entries)
    }

    pub const fn get(self) -> usize {
        self.0
    }
}

impl Capacity {
    pub const fn new(
        lanes: Lanes,
        entries: Entries,
        data: Data,
        bytes: usage::Bytes,
        values: usize,
    ) -> Self {
        Self {
            lanes,
            entries,
            data,
            bytes,
            values,
        }
    }
}

impl Limit {
    pub const fn new(data: Data, bytes: usage::Bytes, values: usize) -> Self {
        Self {
            data,
            bytes,
            values,
        }
    }

    pub const fn data(self) -> Data {
        self.data
    }

    pub const fn bytes(self) -> usage::Bytes {
        self.bytes
    }

    pub const fn values(self) -> usize {
        self.values
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Layout<const ONE: bool = false> {
    plan: pool::Plan<NonZero<u32>>,
    limit: Limit,
    reserve: [usize; 3],
    shared: [usize; 3],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    ZeroLanes,
    LanesTooLarge {
        actual: Lanes,
        maximum: Lanes,
    },
    ZeroEntries,
    ZeroBytes,
    ZeroValues,
    ZeroDataLimit,
    ZeroByteLimit,
    ZeroValueLimit,
    EntriesBelowLanes {
        entries: Entries,
        lanes: Lanes,
    },
    EntriesTooLarge {
        actual: Entries,
        maximum: Entries,
    },
    DataTooLarge {
        actual: Data,
        maximum: Data,
    },
    DataLimitUnattainable {
        requested: Data,
        available: Data,
    },
    ByteLimitUnattainable {
        requested: usage::Bytes,
        available: usage::Bytes,
    },
    ValueLimitUnattainable {
        requested: usize,
        available: usize,
    },
}

impl Layout<false> {
    pub fn new(capacity: Capacity, limit: Limit) -> Result<Self, Error> {
        Self::with_limit(capacity, Some(limit))
    }

    /// Uses the largest per-reply limits attainable by one lane.
    pub fn bounded(capacity: Capacity) -> Result<Self, Error> {
        Self::with_limit(capacity, None)
    }
}

impl Layout<true> {
    pub fn one(
        lanes: Lanes,
        entries: Entries,
        bytes: usage::Bytes,
        values: usize,
        bytemax: usage::Bytes,
        valmax: usize,
    ) -> Result<Self, Error> {
        Self::with_limit(
            Capacity::new(lanes, entries, Data::new(entries.get()), bytes, values),
            Some(Limit::new(Data::new(1), bytemax, valmax)),
        )
    }
}

impl<const ONE: bool> Layout<ONE> {
    fn with_limit(capacity: Capacity, wanted: Option<Limit>) -> Result<Self, Error> {
        let oversize = Error::EntriesTooLarge {
            actual: capacity.entries,
            maximum: MAXIMUM_ENTRIES,
        };
        let plan =
            pool::Plan::fair(capacity.entries.get(), capacity.lanes.get()).map_err(|error| {
                match error {
                    _ if capacity.lanes.get() > u32::MAX as usize => Error::LanesTooLarge {
                        actual: capacity.lanes,
                        maximum: Lanes::new(u32::MAX as usize),
                    },
                    fair::Error::ZeroLanes { .. } => Error::ZeroLanes,
                    fair::Error::TooFewSlots { capacity: 0, .. } => Error::ZeroEntries,
                    fair::Error::TooFewSlots { .. } => Error::EntriesBelowLanes {
                        entries: capacity.entries,
                        lanes: capacity.lanes,
                    },
                    fair::Error::Capacity(_) => oversize,
                }
            })?;
        if capacity.entries.get() > MAXIMUM_ENTRIES.get() {
            return Err(oversize);
        }
        if capacity.data.get() > MAXIMUM_DATA.get() {
            return Err(Error::DataTooLarge {
                actual: capacity.data,
                maximum: MAXIMUM_DATA,
            });
        }
        if capacity.bytes.get() == 0 {
            return Err(Error::ZeroBytes);
        }
        if capacity.values == 0 {
            return Err(Error::ZeroValues);
        }
        if let Some(limit) = wanted {
            if limit.data().get() == 0 {
                return Err(Error::ZeroDataLimit);
            }
            if limit.bytes().get() == 0 {
                return Err(Error::ZeroByteLimit);
            }
            if limit.values() == 0 {
                return Err(Error::ZeroValueLimit);
            }
        } else if capacity.data.get() == 0 {
            return Err(Error::ZeroDataLimit);
        }
        let lanes = NonZero::<usize>::MIN.saturating_add(plan.lane_count().get() as usize - 1);
        let total = [capacity.data.get(), capacity.values, capacity.bytes.get()];
        let reserve = if lanes == NonZero::<usize>::MIN {
            total
        } else {
            total.map(|amount| amount / lanes / 2)
        };
        let shared = array::from_fn(|i| total[i] - reserve[i] * lanes.get());
        let ceiling: [usize; 3] = array::from_fn(|i| shared[i] + reserve[i]);
        let limit = match wanted {
            Some(limit) => {
                if limit.data().get() > ceiling[0] {
                    return Err(Error::DataLimitUnattainable {
                        requested: limit.data(),
                        available: Data::new(ceiling[0]),
                    });
                }
                if limit.values() > ceiling[1] {
                    return Err(Error::ValueLimitUnattainable {
                        requested: limit.values(),
                        available: ceiling[1],
                    });
                }
                if limit.bytes().get() > ceiling[2] {
                    return Err(Error::ByteLimitUnattainable {
                        requested: limit.bytes(),
                        available: usage::Bytes::new(ceiling[2]),
                    });
                }
                limit
            }
            None => Limit::new(
                Data::new(ceiling[0]),
                usage::Bytes::new(ceiling[2]),
                ceiling[1],
            ),
        };
        Ok(Self {
            plan,
            limit,
            reserve,
            shared,
        })
    }

    pub const fn lane_count(self) -> NonZero<u32> {
        self.plan.lane_count()
    }

    /// Maximum outstanding orders attainable by one lane.
    pub const fn order_limit(self) -> NonZero<u32> {
        self.plan.order_limit()
    }

    pub const fn limit(self) -> Limit {
        self.limit
    }

    pub(super) fn into_parts(self) -> (pool::Plan<NonZero<u32>>, credit::Payloads) {
        let limit = [
            self.limit.data.get(),
            self.limit.values,
            self.limit.bytes.get(),
        ];
        (
            self.plan,
            credit::Payloads::new(self.reserve, self.shared, limit),
        )
    }
}

const _: [(); mem::size_of::<Error>()] = [(); 3 * mem::size_of::<usize>()];
const _: [(); mem::size_of::<Result<Layout, Error>>()] = [(); mem::size_of::<Layout>()];
