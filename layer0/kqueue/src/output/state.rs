use std::{num::NonZero, os::fd};

use crate::{
    reactor::retry::{self, Occupied as _},
    store::table::Files,
    table::{
        Files as _,
        change::{self, Id as _, Write as _},
    },
};
use dope_sys::table::change::Index;
use o3::{
    alloc,
    depot::map::{
        self, Plan,
        keyed::{Cell, Dense, Homes, Key, Probe, linked, pool::Owner as _},
    },
};

use crate::{output::pending::Pending, store::hash};

type Links = Box<[Option<linked::Link>]>;

pub struct State<E: retry::Entry> {
    table: linked::Table<Dense<Row<E>>, Links, (), 1>,
}

impl<E: retry::Entry> State<E> {
    pub(crate) fn has_fd(&self, raw: fd::RawFd) -> bool {
        self.table.get(Fd(raw)).is_some()
    }
}

struct Row<E: retry::Entry> {
    target: E::Target,
    record: E::Record,
}

#[derive(Clone, Copy)]
struct Target<T>(T);

#[derive(Clone, Copy)]
struct Fd(fd::RawFd);

impl<E: retry::Entry> Cell for Row<E> {
    fn home(&self) -> u64 {
        hash(self.target.into())
    }
}

impl<E: retry::Entry> Homes<1> for Row<E> {
    fn homes(&self) -> [u64; 1] {
        [hash(E::file(&self.record).fd() as usize)]
    }
}

impl<E: retry::Entry> Probe<Row<E>> for Target<E::Target> {
    fn hash(self) -> u64 {
        hash(self.0.into())
    }

    fn same(self, item: &Row<E>) -> Option<&Row<E>> {
        (item.target == self.0).then_some(item)
    }
}

impl<E: retry::Entry> Key<Row<E>> for Target<E::Target> {
    type Rest = E::Record;

    fn make(self, record: E::Record) -> Row<E> {
        Row {
            target: self.0,
            record,
        }
    }
}

impl<E: retry::Entry> Probe<Row<E>, 1> for Fd {
    fn hash(self) -> u64 {
        hash(self.0 as usize)
    }

    fn same(self, item: &Row<E>) -> Option<&Row<E>> {
        (E::file(&item.record).fd() == self.0).then_some(item)
    }
}

impl<E: retry::Entry> retry::State<E> for State<E> {
    type Vacancy<'a>
        = Vacancy<'a, E>
    where
        Self: 'a;
    type Occupied<'a>
        = Removal<'a, E>
    where
        Self: 'a;

    fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            table: linked::Table::try_new(plan)?,
        })
    }

    fn vacancy(&mut self, pending: E) -> Result<Self::Vacancy<'_>, E> {
        let Ok(map::Entry::Vacant(slot)) = self.table.entry(Target(pending.target())) else {
            return Err(pending);
        };
        if slot.get(Fd(pending.fd())).is_some() {
            return Err(pending);
        }
        Ok(Vacancy { pending, slot })
    }

    fn occupied(&mut self, target: E::Target) -> Option<Self::Occupied<'_>> {
        let row = self.table.occupied(Target(target))?;
        Some(Removal::<E> { row })
    }

    fn occupied_fd(&mut self, raw: fd::RawFd) -> Option<Self::Occupied<'_>> {
        let target = self.table.get(Fd(raw))?.target;
        self.occupied(target)
    }

    fn files(&self) -> impl Iterator<Item = E::File> {
        self.table
            .pool()
            .rows()
            .iter()
            .map(|row| E::file(&row.record))
    }

    fn first(&self) -> Option<E::Target> {
        self.table.pool().rows().first().map(|row| row.target)
    }
}

impl<C: retry::Context> State<Pending<C>> {
    pub(crate) fn cancel<E: retry::Complete<C>>(&mut self) -> Option<E> {
        let last = NonZero::new(self.table.pool().rows().len() as u32)?;
        let Row { target, record } = self.table.held(last)?.into_inner();
        Some(Pending::<C> { target, record }.rejected(dope_sys::Errno::CANCELED))
    }
}

pub struct Removal<'a, E: retry::Entry> {
    row: linked::Occupied<'a, Dense<Row<E>>, Links, (), 1>,
}

impl<C: retry::Context> Removal<'_, Pending<C>> {
    pub fn cancel(
        self,
        files: &mut Files<C::Slots>,
    ) -> Result<(), Index<<C::Slots as change::Slots>::Index>> {
        if let Some(interest) = files.write(self.record().file)? {
            interest.cancel();
        }
        self.remove();
        Ok(())
    }
}

impl<E: retry::Entry> retry::Occupied for Removal<'_, E> {
    type Entry = E;

    fn record(&self) -> &E::Record {
        &self.row.get().record
    }

    fn remove(self) -> E {
        let Row { target, record } = self.row.into_inner();
        E::from_parts(target, record)
    }
}

pub struct Vacancy<'a, E: retry::Entry> {
    pending: E,
    slot: linked::Vacant<'a, Dense<Row<E>>, Links, Target<E::Target>, (), 1>,
}

impl<E: retry::Entry> retry::Vacancy for Vacancy<'_, E> {
    fn commit(self) {
        self.slot.insert(self.pending.into_parts().1);
    }
}
