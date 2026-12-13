pub mod change;
use dope_sys::table::{
    Install,
    change::{Filter, Index},
    closed,
};
pub mod registry;
use std::os::fd;

use o3::alloc;

mod slots;
pub use slots::Slots;

type Interest<T, S> = Result<T, Error<<S as change::Slots>::Index, <S as Slots>::Missing>>;

/// Exact table or changelist absence while acquiring a descriptor interest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error<I, M> {
    Missing(M),
    Index(Index<I>),
}

pub trait Files<S: Slots>: Sized {
    type Handle;
    type Changes: change::Changes<Slots = S>;

    fn try_new(layout: S::Layout) -> Result<Self, alloc::Error>;
    fn can_accept(&self) -> bool;
    fn establish(&mut self, handle: Self::Handle) -> Result<S::Accepted, Self::Handle>;
    fn close(&mut self, slot: S::Physical) -> closed::File<S::Missing>;
    fn install(&mut self, slot: S::Owned, handle: Self::Handle) -> Result<(), Install<S::Index>>;
    fn raw(&self, slot: S::Physical) -> Option<fd::RawFd>;
    fn borrow(&self, slot: S::Physical) -> Option<fd::BorrowedFd<'_>>;
    fn try_socket(
        &self,
        id: <Self::Changes as change::Changes>::Id,
    ) -> Result<&Self::Handle, S::Missing>;
    fn try_read(
        &mut self,
        slot: S::Physical,
    ) -> Interest<<Self::Changes as change::Changes>::Read<'_>, S>;
    fn try_write(
        &mut self,
        slot: S::Physical,
    ) -> Interest<<Self::Changes as change::Changes>::Write<'_>, S>;
    fn read(
        &mut self,
        id: <Self::Changes as change::Changes>::Id,
    ) -> Result<Option<<Self::Changes as change::Changes>::Read<'_>>, Index<S::Index>>;
    fn write(
        &mut self,
        id: <Self::Changes as change::Changes>::Id,
    ) -> Result<Option<<Self::Changes as change::Changes>::Write<'_>>, Index<S::Index>>;
    fn try_delete(
        &mut self,
        entries: impl Iterator<Item = (<Self::Changes as change::Changes>::Id, Filter)>,
    ) -> Result<<Self::Changes as change::Changes>::Deletion<'_>, Index<S::Index>>;
    fn changes(&self) -> &Self::Changes;
    fn edit(&mut self) -> &mut Self::Changes;
}
