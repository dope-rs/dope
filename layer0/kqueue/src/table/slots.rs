use std::os::fd;

use crate::table::change;

pub trait Slots: change::Slots {
    type Layout: Copy + Into<(Self::Capacity, Self::Capacity)>;
    type Owned: Copy + Into<Self::Physical>;
    type Accepted: TryFrom<(u32, Self::Capacity)>;
    type Missing: Copy + Eq;

    fn excludes(capacity: Self::Capacity, index: Self::Index) -> Option<Self::Missing>;
    fn backing(index: Self::Index) -> Self::Missing;
    fn vacant(index: Self::Index) -> Self::Missing;
    fn replaced(index: Self::Index, expected: fd::RawFd, actual: fd::RawFd) -> Self::Missing;
}
