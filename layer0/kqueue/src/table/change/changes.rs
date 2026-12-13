use o3::{
    alloc,
    mem::{Lease, quota},
};

use crate::table::change;
use dope_sys::table::change::{Filter, Index};

pub trait Changes: Sized {
    type Slots: super::Slots;
    type Id: change::Id<Slot = <Self::Slots as super::Slots>::Physical>;
    type Read<'a>: change::Interest<Id = Self::Id, Data = <Self::Slots as super::Slots>::Data>
    where
        Self: 'a;
    type Write<'a>: change::Write
        + change::Interest<Id = Self::Id, Data = <Self::Slots as super::Slots>::Data>
    where
        Self: 'a;
    type Tail<'a>: change::Tail
    where
        Self: 'a;
    type Deletion<'a>: change::Delete
    where
        Self: 'a;

    fn try_new(capacity: <Self::Slots as super::Slots>::Capacity) -> Result<Self, alloc::Error>;
    fn read(&mut self, id: Self::Id) -> Option<Self::Read<'_>>;
    fn write(&mut self, id: Self::Id) -> Option<Self::Write<'_>>;
    fn try_delete(
        &mut self,
        entries: impl Iterator<
            Item = Result<Option<(Self::Id, Filter)>, Index<<Self::Slots as super::Slots>::Index>>,
        >,
    ) -> Result<Self::Deletion<'_>, Index<<Self::Slots as super::Slots>::Index>>;
    fn is_empty(&self) -> bool;
    fn len(&self) -> usize;
    fn batch<Tag>(&mut self, budget: &mut Lease<quota::Return<'_, Tag, usize>>) -> Self::Tail<'_>;
    fn tail(&mut self, limit: usize) -> Self::Tail<'_>;
}
