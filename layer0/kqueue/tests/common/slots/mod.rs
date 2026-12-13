pub mod inputs;

use std::{num::NonZero, os::fd};

use dope_kqueue::table::{self, change};
use o3::base::num::bounded;

use crate::common::slots::inputs::{Accepted, Layout, Missing, Physical};

#[derive(Debug)]
pub struct Slots;

impl change::Slots for Slots {
    type Index = Index;
    type Physical = Physical;
    type Capacity = Capacity;
    type Data = NonZero<usize>;
}

impl table::Slots for Slots {
    type Layout = Layout;
    type Owned = Physical;
    type Accepted = Accepted;
    type Missing = Missing;

    fn excludes(capacity: Capacity, index: Index) -> Option<Missing> {
        (index.get() >= capacity.get()).then_some(Missing::Bounds(index))
    }
    fn backing(index: Index) -> Missing {
        Missing::Backing { index }
    }
    fn vacant(index: Index) -> Missing {
        Missing::Vacant { index }
    }

    fn replaced(index: Index, expected: fd::RawFd, actual: fd::RawFd) -> Missing {
        Missing::Replaced {
            index,
            expected,
            actual,
        }
    }
}

type Capacity = bounded::raw::U32<0, 4>;
type Index = bounded::raw::U32<0, 3>;
