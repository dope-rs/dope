use std::{num::NonZero, os::fd};

use crate::{
    Held, Table,
    output::File,
    reactor::retry::{self, Context},
    store::{
        change::{Id, Interest},
        done::Vacancy,
        record::{Echo, Fd, Row},
        table::Files,
    },
    table::change,
};
use dope_sys::{Errno, io::socket, table::change::Index};
use o3::{
    alloc,
    depot::map::{
        self, Plan,
        keyed::{Key, pool::Owner as _},
    },
};

type Pending<C> =
    Row<<C as Context>::Key, <<C as Context>::Slots as change::Slots>::Physical, Kind<C>>;

pub(super) enum Kind<C: Context> {
    Data(socket::Pending<C::Hold>),
    Connect,
}

impl<C: Context> Key<Pending<C>> for Echo<C::Key> {
    type Rest = (Id<<C::Slots as change::Slots>::Physical>, Kind<C>);
    fn make(self, (file, kind): Self::Rest) -> Pending<C> {
        Row::new(file, self.0, kind)
    }
}

impl<C: Context> Pending<C> {
    pub(super) fn rejected<E: retry::Complete<C>>(self, errno: Errno) -> E {
        match self.kind {
            Kind::Data(_) => E::sent(self.key, Err(errno)),
            Kind::Connect => E::connected(self.key, Err(errno)),
        }
    }
}

pub struct State<C: Context> {
    table: Table<Pending<C>>,
}

impl<C: Context> State<C> {
    pub fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            table: Table::try_new(plan)?,
        })
    }

    pub(crate) fn has_fd(&self, raw: fd::RawFd) -> bool {
        self.table.get(Fd(raw)).is_some()
    }

    pub(super) fn insert<E: retry::Complete<C>>(
        &mut self,
        file: Interest<'_, C::Slots, { libc::EVFILT_WRITE }>,
        key: C::Key,
        kind: Kind<C>,
        errno: dope_sys::Errno,
        vacant: Vacancy<'_, E>,
    ) {
        let id = file.id();
        if let Ok(map::Entry::Vacant(slot)) = self.table.entry(Echo(key))
            && slot.get(Fd(id.fd())).is_none()
        {
            file.arm(super::ARM, key.into());
            slot.insert((id, kind));
            return;
        }
        vacant.push(Pending::<C>::new(id, key, kind).rejected(errno));
    }

    pub fn occupied(&mut self, key: C::Key) -> Option<Removal<'_, C>> {
        Some(Removal {
            row: self.table.occupied(Echo(key))?,
        })
    }

    pub fn occupied_fd(&mut self, raw: fd::RawFd) -> Option<Removal<'_, C>> {
        let key = self.table.get(Fd(raw))?.key;
        self.occupied(key)
    }

    pub fn files(&self) -> impl Iterator<Item = File<C>> {
        self.table.pool().rows().iter().map(Pending::<C>::file)
    }

    pub(crate) fn cancel<E: retry::Complete<C>>(&mut self) -> Option<E> {
        let last = NonZero::new(self.table.pool().rows().len() as u32)?;
        Some(
            self.table
                .held(last)?
                .into_inner()
                .rejected(dope_sys::Errno::CANCELED),
        )
    }
}

pub struct Removal<'a, C: Context> {
    pub(super) row: Held<'a, Pending<C>>,
}

impl<C: Context> Removal<'_, C> {
    pub fn file(&self) -> File<C> {
        self.row.get().file
    }

    pub fn cancel(
        self,
        files: &mut Files<C::Slots>,
    ) -> Result<(), Index<<C::Slots as change::Slots>::Index>> {
        if let Some(interest) = files.tracked::<{ libc::EVFILT_WRITE }>(self.file())? {
            interest.cancel();
        }
        self.row.into_inner();
        Ok(())
    }
}
