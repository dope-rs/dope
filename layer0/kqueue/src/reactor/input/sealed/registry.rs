use dope_sys::{
    Errno,
    io::reactor::read,
    table::{
        Files as _,
        change::{self, Id as _, Interest as _},
        registry::{self, Entry as _, Failure, Query},
    },
};
use o3::{
    alloc,
    depot::{
        map::{
            self, Plan,
            keyed::{self, Dense, Probe, linked},
        },
        queue::indexed::fifo::store::Store,
    },
};
use std::{num::NonZero, os::fd};

use crate::{
    reactor::input::{Key, sealed::Slot},
    store::{hash, table::Files},
};

type Links = Box<[Option<linked::Link>]>;
type Table<C> = linked::Table<Dense<Slot<C>>, Links, (), 1>;
type Row<'a, C> = linked::Occupied<'a, Dense<Slot<C>>, Links, (), 1>;
type Resume = Store<Key, (), 2, ()>;

pub struct Reads<C: read::Context> {
    table: Table<C>,
    resume: Resume,
}

#[derive(Clone, Copy)]
struct Exact(Key);

#[derive(Clone, Copy)]
struct Echo<K>(K);

#[derive(Clone, Copy)]
struct Echoed<K> {
    echo: K,
    family: read::Family,
}

#[derive(Clone, Copy)]
struct Fd(fd::RawFd);

pub struct Vacancy<'a, C: read::Context> {
    slot: linked::Vacant<'a, Dense<Slot<C>>, Links, Slot<C>, (), 1>,
}

impl<C: read::Context> Probe<Slot<C>> for Exact {
    fn hash(self) -> u64 {
        hash(Slot::<C>::key(self.0))
    }

    fn same(self, item: &Slot<C>) -> Option<&Slot<C>> {
        (item.id() == self.0).then_some(item)
    }
}

impl<C: read::Context> Probe<Slot<C>> for Echo<C::Key> {
    fn hash(self) -> u64 {
        hash(self.0.into())
    }

    fn same(self, item: &Slot<C>) -> Option<&Slot<C>> {
        (item.echo() == self.0).then_some(item)
    }
}

impl<C: read::Context> Probe<Slot<C>> for Echoed<C::Key> {
    fn hash(self) -> u64 {
        hash(self.echo.into())
    }

    fn same(self, item: &Slot<C>) -> Option<&Slot<C>> {
        (item.echo() == self.echo && item.family() == self.family).then_some(item)
    }
}

impl<C: read::Context> Probe<Slot<C>, 1> for Fd {
    fn hash(self) -> u64 {
        hash(self.0 as usize)
    }

    fn same(self, item: &Slot<C>) -> Option<&Slot<C>> {
        (item.file().fd() == self.0).then_some(item)
    }
}

impl<C: read::Context> registry::Vacancy for Vacancy<'_, C> {
    type Echo = C::Key;

    fn insert(self) -> C::Key {
        let echo = self.slot.key().echo();
        self.slot.insert(());
        echo
    }
}

pub struct Occupied<'a, C: read::Context> {
    slot: Row<'a, C>,
    resume: &'a Resume,
}

impl<C: read::Context> Reads<C> {
    pub fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            table: linked::Table::try_new(plan)?,
            resume: Resume::try_new(plan.capacity().get())?,
        })
    }

    pub fn try_vacant(&mut self, slot: Slot<C>) -> Result<Vacancy<'_, C>, (Slot<C>, Failure)> {
        if slot.index() as usize >= self.resume.capacity() {
            return Err((slot, Failure::Slot));
        }
        let vacant = match self.table.entry(slot) {
            Ok(map::Entry::Vacant(vacant)) => vacant,
            Ok(map::Entry::Occupied(_)) => return Err((slot, Failure::TargetOccupied)),
            Err(keyed::Full) => return Err((slot, Failure::TargetFull)),
        };
        if vacant.get(Fd(slot.file().fd())).is_some() {
            return Err((slot, Failure::FileOccupied));
        }
        Ok(Vacancy { slot: vacant })
    }

    pub fn occupied(&mut self, echo: C::Key, family: read::Family) -> Option<Occupied<'_, C>> {
        let slot = self.table.occupied(Echoed { echo, family })?;
        Some(Occupied {
            slot,
            resume: &self.resume,
        })
    }

    pub fn take(&mut self, id: Key) -> Option<Slot<C>> {
        let slot = self.table.occupied(Exact(id))?;
        Some(remove(slot.into_inner(), &self.resume))
    }

    pub fn remove_fd(
        &mut self,
        raw: fd::RawFd,
        owner: &mut Files<C::Slots>,
    ) -> Result<Option<C::Key>, change::Index<<C::Slots as change::raw::Slots>::Index>> {
        let Some(slot) = by_fd(&mut self.table, raw) else {
            return Ok(None);
        };
        let interest = owner.read(slot.get().file())?;
        let slot = remove(slot.into_inner(), &self.resume);
        if let Some(file) = interest {
            file.discard();
        }
        Ok(Some(slot.echo()))
    }

    pub fn operation(&self, id: Key) -> Option<Slot<C>> {
        self.get(Query::Exact(id)).copied()
    }

    pub fn resolve(&self, echo: C::Key) -> Option<(Key, Slot<C>)> {
        let slot = self.get(Query::Echo(echo))?;
        Some((slot.id(), *slot))
    }

    pub fn find(
        &self,
        echo: C::Key,
        family: read::Family,
    ) -> Option<<Slot<C> as registry::Entry>::File> {
        let slot = self.table.get(Echoed { echo, family })?;
        Some(slot.file())
    }

    pub fn queue_resume(&mut self, id: Key) {
        if let Some(slot) = self.get(Query::Exact(id)) {
            self.enqueue::<0>(slot.index(), id);
        }
    }

    pub fn pop_resume(&mut self) -> Option<Key> {
        self.resume.queue::<0>().pop_front().map(|item| item.2)
    }

    pub(crate) fn next(&mut self, free: bool) -> Option<Key> {
        if free && let Some((_, _, key)) = self.resume.queue::<1>().pop_front() {
            return Some(key);
        }
        self.pop_resume()
    }

    pub(crate) fn can_resume(&self, free: bool) -> bool {
        !self.resume.queue::<0>().is_empty() || free && !self.resume.queue::<1>().is_empty()
    }

    pub fn files(&self) -> impl Iterator<Item = <Slot<C> as registry::Entry>::File> {
        self.table.pool().rows().iter().map(Slot::<C>::file)
    }

    pub fn clear(&mut self) {
        self.table.clear();
        while self.next(true).is_some() {}
    }
}

impl<C: read::Context> Reads<C> {
    pub(crate) fn get(&self, query: Query<Slot<C>>) -> Option<&Slot<C>> {
        match query {
            Query::Exact(id) => self.table.get(Exact(id)),
            Query::Echo(echo) => self.table.get(Echo(echo)),
        }
    }

    pub(crate) fn enqueue<const Q: usize>(&self, index: u32, id: Key) {
        if let Some(entry) = self.resume.get(index as usize)
            && !entry.is_linked::<0>()
            && !entry.is_linked::<1>()
        {
            entry.push::<Q>(id);
        }
    }
}

fn by_fd<C: read::Context>(table: &mut Table<C>, raw: fd::RawFd) -> Option<Row<'_, C>> {
    let id = table.get(Fd(raw))?.id();
    table.occupied(Exact(id))
}

pub(crate) fn cancel<C: read::Context, E: read::Complete<Key = C::Key>>(
    reads: &mut Reads<C>,
) -> Option<E> {
    let last = NonZero::new(reads.table.pool().rows().len() as u32)?;
    let slot = remove(reads.table.held(last)?.into_inner(), &reads.resume);
    Some(super::fail(slot.echo(), slot.family(), Errno::CANCELED))
}

fn remove<C: read::Context>(slot: Slot<C>, resume: &Resume) -> Slot<C> {
    let id = slot.id();
    if let Some(entry) = resume.get(slot.index() as usize) {
        if entry.get::<0>() == Some(id) {
            entry.clear::<0>();
        } else if entry.get::<1>() == Some(id) {
            entry.clear::<1>();
        }
    }
    slot
}

impl<C: read::Context> registry::Occupied for Occupied<'_, C> {
    type Entry = Slot<C>;

    fn get(&self) -> &Slot<C> {
        self.slot.get()
    }

    fn remove(self) -> Slot<C> {
        remove(self.slot.into_inner(), self.resume)
    }
}
