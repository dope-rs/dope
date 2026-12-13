use std::os::fd::{self, AsFd as _, AsRawFd as _};

use crate::table::{
    self, Error,
    change::{self, Changes as _, Id as _},
};
use dope_sys::{
    io::{fd::Fd as _, socket::Prepare as _},
    table::{
        Install,
        change::{Filter, Index},
        closed,
    },
};
use o3::{
    alloc,
    depot::{
        self, capacity,
        index::{self, bitmap, set},
    },
};

use crate::{
    Backend,
    sockets::Handle,
    store::change::{Changes, Id, Interest},
};

type Watch<'a, S, const FILTER: i16> = (fd::BorrowedFd<'a>, Interest<'a, S, FILTER>);

pub struct Files<S: table::Slots> {
    table: Box<[Option<Handle>]>,
    accepted: S::Capacity,
    available: set::State,
    capacity: S::Capacity,
    changes: Changes<S>,
}

impl<S: table::Slots> table::Files<S> for Files<S> {
    type Handle = Handle;
    type Changes = Changes<S>;

    fn try_new(layout: S::Layout) -> Result<Self, alloc::Error> {
        let (capacity, accepted) = layout.into();
        let changes = Changes::try_new(capacity)?;
        let count = depot::raw::Compact::into_raw(capacity) as usize;
        let table = alloc::Global.try_default(count)?;
        let domain = capacity::Count::new(depot::raw::Compact::into_raw(accepted)).into();
        Ok(Self {
            table,
            accepted,
            available: set::State::try_new(domain, [bitmap::Fill::Full])?,
            capacity,
            changes,
        })
    }

    fn can_accept(&self) -> bool {
        !self.available.is_empty(set::Id::at::<0>())
    }

    fn establish(&mut self, handle: Handle) -> Result<S::Accepted, Handle> {
        let Some(vacant) = self
            .available
            .take_from(set::Id::at::<0>(), index::Ordinal::new(0))
        else {
            return Err(handle);
        };
        let index = vacant.index().raw();
        if let Ok(accepted) = S::Accepted::try_from((index as u32, self.accepted))
            && let Some(entry) = self.table.get_mut(index)
        {
            *entry = Some(handle);
            return Ok(accepted);
        }
        vacant.restore();
        Err(handle)
    }

    fn close(&mut self, slot: S::Physical) -> closed::File<S::Missing> {
        let index = slot.into();
        if let Some(cause) = S::excludes(self.capacity, index) {
            return closed::File::Missing(cause);
        }
        let offset = depot::raw::Compact::into_raw(index) as usize;
        let Some(entry) = self.table.get_mut(offset) else {
            return closed::File::Missing(S::backing(index));
        };
        let Some(handle) = entry.take() else {
            return closed::File::Missing(S::vacant(index));
        };
        self.changes.discard(offset);
        self.availability(index, true);
        closed::File::Closed(Backend::close(Backend::into_fd(handle)))
    }

    fn install(&mut self, slot: S::Owned, handle: Handle) -> Result<(), Install<S::Index>> {
        let physical: S::Physical = slot.into();
        let index = physical.into();
        let Some(entry) = self
            .table
            .get_mut(depot::raw::Compact::into_raw(index) as usize)
        else {
            return Err(Install::Index(index));
        };
        if entry.is_some() {
            return Err(Install::Occupied(index));
        }
        *entry = Some(handle);
        self.availability(index, false);
        Ok(())
    }

    fn raw(&self, slot: S::Physical) -> Option<fd::RawFd> {
        self.borrow(slot).map(|fd| fd.as_raw_fd())
    }

    fn borrow(&self, slot: S::Physical) -> Option<fd::BorrowedFd<'_>> {
        self.table
            .get(<S::Index as depot::raw::Compact>::into_raw(slot.into()) as usize)
            .and_then(Option::as_ref)
            .map(fd::AsFd::as_fd)
    }

    fn try_socket(&self, id: Id<S::Physical>) -> Result<&Handle, S::Missing> {
        let index = (id.slot()).into();
        let handle = Self::handle(&self.table, self.capacity, index)?;
        let actual = handle.as_fd().as_raw_fd();
        if actual != id.fd() {
            return Err(S::replaced(index, id.fd(), actual));
        }
        Ok(handle)
    }

    fn try_read(
        &mut self,
        slot: S::Physical,
    ) -> Result<<Self::Changes as change::Changes>::Read<'_>, Error<S::Index, S::Missing>> {
        Ok(self.output(slot)?.1)
    }

    fn try_write(
        &mut self,
        slot: S::Physical,
    ) -> Result<<Self::Changes as change::Changes>::Write<'_>, Error<S::Index, S::Missing>> {
        Ok(self.output(slot)?.1)
    }

    fn read(
        &mut self,
        id: Id<S::Physical>,
    ) -> Result<Option<<Self::Changes as change::Changes>::Read<'_>>, Index<S::Index>> {
        self.tracked(id, Filter::Read)
    }

    fn write(
        &mut self,
        id: Id<S::Physical>,
    ) -> Result<Option<<Self::Changes as change::Changes>::Write<'_>>, Index<S::Index>> {
        self.tracked(id, Filter::Write)
    }

    fn try_delete(
        &mut self,
        entries: impl Iterator<Item = (Id<S::Physical>, Filter)>,
    ) -> Result<<Changes<S> as change::Changes>::Deletion<'_>, Index<S::Index>> {
        let table = &self.table;
        self.changes.try_delete(entries.map(|(id, filter)| {
            let index = (id.slot()).into();
            let error = Index::new(index, filter);
            Ok(Self::matches(table, id, error)?.then_some((id, filter)))
        }))
    }

    fn changes(&self) -> &Self::Changes {
        &self.changes
    }

    fn edit(&mut self) -> &mut Self::Changes {
        &mut self.changes
    }
}

impl<S: table::Slots> Files<S> {
    pub(crate) fn output<const FILTER: i16>(
        &mut self,
        slot: S::Physical,
    ) -> Result<Watch<'_, S, FILTER>, Error<S::Index, S::Missing>> {
        let index = slot.into();
        let socket = Self::handle(&self.table, self.capacity, index)
            .map_err(Error::Missing)?
            .as_fd();
        let interest = self
            .changes
            .interest(
                Id::new(slot, socket.as_raw_fd()),
                Interest::<S, FILTER>::KIND,
            )
            .ok_or(Error::Index(Index::new(index, Interest::<S, FILTER>::KIND)))?;
        Ok((socket, interest))
    }

    fn tracked<const FILTER: i16>(
        &mut self,
        id: Id<S::Physical>,
        filter: Filter,
    ) -> Result<Option<Interest<'_, S, FILTER>>, Index<S::Index>> {
        let error = Index::new(id.slot().into(), filter);
        if !Self::matches(&self.table, id, error)? {
            return Ok(None);
        }
        self.changes.interest(id, filter).map(Some).ok_or(error)
    }

    /// Records one availability transition for `index`.
    ///
    /// The bitmap spans exactly the accepted prefix. Outbound slots live beyond
    /// that prefix and are never tracked, so their transitions leave it intact.
    fn availability(&self, index: S::Index, free: bool) {
        let Ok(vacant) = self.available.try_entry(index::Ordinal::new(
            depot::raw::Compact::into_raw(index) as usize,
        )) else {
            return;
        };
        if free {
            vacant.set(set::Id::at::<0>());
        } else {
            vacant.clear(set::Id::at::<0>());
        }
    }

    fn handle(
        table: &[Option<Handle>],
        capacity: S::Capacity,
        index: S::Index,
    ) -> Result<&Handle, S::Missing> {
        if let Some(cause) = S::excludes(capacity, index) {
            return Err(cause);
        }
        let Some(entry) = table.get(depot::raw::Compact::into_raw(index) as usize) else {
            return Err(S::backing(index));
        };
        let Some(handle) = entry else {
            return Err(S::vacant(index));
        };
        Ok(handle)
    }

    fn matches(
        table: &[Option<Handle>],
        id: Id<S::Physical>,
        error: Index<S::Index>,
    ) -> Result<bool, Index<S::Index>> {
        let entry = table
            .get(<S::Index as depot::raw::Compact>::into_raw(id.slot().into()) as usize)
            .ok_or(error)?;
        Ok(entry
            .as_ref()
            .is_some_and(|handle| handle.as_fd().as_raw_fd() == id.fd()))
    }
}
