use crate::{
    reactor::{read, watch::Poll},
    table::change,
};
use dope_sys::{
    Errno,
    io::reactor::ready,
    table::{change::Index, registry::Failure},
};
use o3::{
    alloc,
    depot::{
        capacity::Full,
        map::{
            self, Plan,
            keyed::{self, Dense, Probe, linked, pool::Owner as _},
        },
        queue::indexed::fifo,
    },
};
use std::{num::NonZero, os::fd};

use crate::{
    Held, Links, Table,
    reactor::input::{File, Request},
    store::{
        hash,
        record::{Echo, Fd, Row},
        table::Files,
    },
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Key {
    pub(in crate::reactor::input) key: usize,
    pub(in crate::reactor::input) kind: Kind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind<A = (), D = ()> {
    Accept(A),
    Recv,
    Message(D),
}

impl<A, D> Kind<A, D> {
    pub(in crate::reactor::input) fn tag(&self) -> Kind {
        match self {
            Self::Accept(_) => Kind::Accept(()),
            Self::Recv => Kind::Recv,
            Self::Message(_) => Kind::Message(()),
        }
    }
}

type Slot<C> = Row<
    <C as read::Context>::Key,
    <<C as read::Context>::Slots as change::Slots>::Physical,
    Request<C>,
>;

impl<K: Copy + Into<usize>, S: Copy + Eq + Into<u32>, A, D> Row<K, S, Kind<A, D>> {
    pub fn id(&self) -> Key {
        Key {
            key: self.key.into(),
            kind: self.kind.tag(),
        }
    }

    pub(super) fn index(&self) -> u32 {
        self.file.slot().into()
    }

    pub fn family(&self) -> read::Family {
        match &self.kind {
            Kind::Accept(_) => read::Family::Accept,
            Kind::Recv | Kind::Message(_) => read::Family::Recv,
        }
    }
}

impl<K: Copy + Into<usize>, S: Copy, A: Copy, D: Copy> Probe<Self> for Row<K, S, Kind<A, D>> {
    fn hash(self) -> u64 {
        hash(self.key.into())
    }
    fn same(self, item: &Self) -> Option<&Self> {
        (Into::<usize>::into(item.key) == self.key.into()).then_some(item)
    }
}

impl<K: Copy + Into<usize>, S: Copy, A: Copy, D: Copy> keyed::Key<Self> for Row<K, S, Kind<A, D>> {
    type Rest = ();
    fn make(self, (): ()) -> Self {
        self
    }
}

type Resume = fifo::raw::Store<Key, (), 2, ()>;

pub struct Reads<C: read::Context> {
    table: Table<Slot<C>>,
    resume: Resume,
}

pub enum Query<K> {
    Exact(Key),
    Echo(K),
}

impl<K: Copy + Into<usize>, S: Copy + Eq + Into<u32>, A, D> Probe<Row<K, S, Kind<A, D>>> for Key {
    fn hash(self) -> u64 {
        hash(self.key)
    }
    fn same(self, item: &Row<K, S, Kind<A, D>>) -> Option<&Row<K, S, Kind<A, D>>> {
        (item.id() == self).then_some(item)
    }
}

pub struct Vacancy<'a, C: read::Context> {
    slot: linked::Vacant<'a, Dense<Slot<C>>, Links, Slot<C>, (), 1>,
}

impl<C: read::Context> Vacancy<'_, C> {
    pub fn insert(self) -> C::Key {
        let echo = self.slot.key().key;
        self.slot.insert(());
        echo
    }
}

pub struct Occupied<'a, C: read::Context> {
    slot: Held<'a, Slot<C>>,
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
            Err(Full) => return Err((slot, Failure::TargetFull)),
        };
        if vacant.get(Fd(slot.file().fd())).is_some() {
            return Err((slot, Failure::FileOccupied));
        }
        Ok(Vacancy { slot: vacant })
    }

    pub fn occupied(&mut self, query: Query<C::Key>) -> Option<Occupied<'_, C>> {
        let slot = match query {
            Query::Exact(id) => self.table.occupied(id)?,
            Query::Echo(echo) => self.table.occupied(Echo(echo))?,
        };
        Some(Occupied {
            slot,
            resume: &self.resume,
        })
    }

    pub fn remove_fd(
        &mut self,
        raw: fd::RawFd,
        owner: &mut Files<C::Slots>,
    ) -> Result<Option<C::Key>, Index<<C::Slots as change::Slots>::Index>> {
        let Some(slot) = self.table.get(Fd(raw)) else {
            return Ok(None);
        };
        let Some(held) = self.occupied(Query::Exact(slot.id())) else {
            return Ok(None);
        };
        let interest = owner.tracked::<{ libc::EVFILT_READ }>(held.get().file)?;
        let slot = held.remove();
        if let Some(file) = interest {
            file.discard();
        }
        Ok(Some(slot.key))
    }

    pub(crate) fn next(&mut self, free: bool) -> Option<Key> {
        if free && let Some((_, _, key)) = self.resume.queue::<1>().pop_front() {
            return Some(key);
        }
        self.resume.queue::<0>().pop_front().map(|item| item.2)
    }

    pub(crate) fn can_resume(&self, free: bool) -> bool {
        !self.resume.queue::<0>().is_empty() || free && !self.resume.queue::<1>().is_empty()
    }

    pub fn files(&self) -> impl Iterator<Item = File<C>> {
        self.table.pool().rows().iter().map(Slot::<C>::file)
    }

    pub(crate) fn has_fd(&self, raw: fd::RawFd) -> bool {
        self.table.get(Fd(raw)).is_some()
    }
}

pub(crate) fn cancel<C: read::Context, E: read::Complete<Key = C::Key>>(
    reads: &mut Reads<C>,
) -> Option<E> {
    let last = NonZero::new(reads.table.pool().rows().len() as u32)?;
    let slot = remove::<C>(reads.table.held(last)?.into_inner(), &reads.resume);
    Some(super::fail(slot.key, slot.family(), Errno::CANCELED))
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

impl<C: read::Context> Occupied<'_, C> {
    pub fn cancel(
        self,
        files: &mut Files<C::Slots>,
    ) -> Result<(), Index<<C::Slots as change::Slots>::Index>> {
        if let Some(interest) = files.tracked::<{ libc::EVFILT_READ }>(self.get().file())? {
            interest.delete();
        }
        self.remove();
        Ok(())
    }

    pub fn get(&self) -> &Slot<C> {
        self.slot.get()
    }

    pub fn remove(self) -> Slot<C> {
        remove::<C>(self.slot.into_inner(), self.resume)
    }

    pub(super) fn enqueue<const Q: usize>(&self) {
        let slot = self.get();
        if let Some(entry) = self.resume.get(slot.index() as usize)
            && !entry.is_linked::<0>()
            && !entry.is_linked::<1>()
        {
            entry.push::<Q>(slot.id());
        }
    }

    pub fn socket<'a, F>(
        &self,
        files: &'a Files<C::Slots>,
        poll: &mut Poll<C::Slots, F>,
    ) -> Option<&'a crate::sockets::Handle>
    where
        F: ready::Failure<
                Operation = (),
                Index = <C::Slots as change::Slots>::Index,
                Missing = <C::Slots as crate::table::Slots>::Missing,
            >,
    {
        if poll.is_failed() {
            return None;
        }
        let slot = self.get();
        match files.try_socket(slot.file) {
            Ok(file) => Some(file),
            Err(cause) => {
                poll.fail(F::missing((), cause));
                None
            }
        }
    }
}
