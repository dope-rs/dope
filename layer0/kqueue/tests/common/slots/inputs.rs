use std::os::fd;

use crate::common::slots::{Capacity, Index};

#[derive(Debug)]
pub struct Accepted(Physical);

impl Accepted {
    pub fn physical(&self) -> Physical {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Missing {
    Bounds(Index),
    Backing {
        index: Index,
    },
    Vacant {
        index: Index,
    },
    Replaced {
        index: Index,
        expected: fd::RawFd,
        actual: fd::RawFd,
    },
}

impl TryFrom<(u32, Capacity)> for Accepted {
    type Error = (u32, Capacity);

    fn try_from((index, capacity): (u32, Capacity)) -> Result<Self, Self::Error> {
        if index < capacity.get() {
            Ok(Self(Physical(Index::new(index).ok_or((index, capacity))?)))
        } else {
            Err((index, capacity))
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Layout;

impl From<Layout> for (Capacity, Capacity) {
    fn from(_: Layout) -> Self {
        (Capacity::exact::<2>(), Capacity::exact::<1>())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Physical(pub(super) Index);

impl Physical {
    pub(crate) fn at<const VALUE: u32>() -> Self {
        Self(Index::exact::<VALUE>())
    }

    pub fn index(self) -> Index {
        self.0
    }
}

impl From<Physical> for Index {
    fn from(slot: Physical) -> Self {
        slot.0
    }
}

impl From<Physical> for u32 {
    fn from(slot: Physical) -> Self {
        slot.0.get()
    }
}
