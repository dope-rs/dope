mod occupied;

use dope_sys::{
    io::reactor::read,
    table::{
        Files as _,
        change::{self, Id as _, Interest as _},
        registry::{self, Entry as _, Failure, Occupied as _, Query},
    },
};
use o3::{
    alloc,
    depot::{
        self,
        map::{self, Plan},
        queue::indexed::fifo,
    },
};
pub(super) use occupied::Occupied;
use std::os::fd;

use crate::{
    reactor::input::{Key, Slot},
    store::{hash, registry::Vacancy, table::Files},
};

pub struct Registry<C: read::Context> {
    slots: map::raw::Flat<Slot<C>>,
    by_fd: map::raw::Flat<(fd::RawFd, u64)>,
    resume: fifo::List<Key>,
}

impl<C: read::Context> registry::State<C::Slots, Slot<C>> for Registry<C> {
    type Files = Files<C::Slots>;
    type Vacancy<'a>
        = Vacancy<'a, C>
    where
        Self: 'a;
    type Occupied<'a>
        = Occupied<'a, C>
    where
        Self: 'a;

    fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: map::raw::Flat::try_new(plan)?,
            by_fd: map::raw::Flat::try_new(plan)?,
            resume: fifo::List::try_count(plan.capacity())?,
        })
    }

    fn try_vacant(&mut self, slot: Slot<C>) -> Result<Self::Vacancy<'_>, (Slot<C>, Failure)> {
        let key = Slot::<C>::key(slot.id());
        if slot.index() as usize >= self.resume.capacity() {
            return Err((slot, Failure::Slot));
        }
        let hash_key = hash(key);
        let vacant = match self
            .slots
            .try_entry(hash_key, |entry| Slot::<C>::key(entry.id()) == key)
        {
            Some(map::Entry::Vacant(vacant)) => vacant,
            Some(map::Entry::Occupied(_)) => return Err((slot, Failure::TargetOccupied)),
            None => return Err((slot, Failure::TargetFull)),
        };
        let raw = slot.file().fd();
        // SAFETY: both indices have the same capacity and change together. The
        // retained primary vacancy proves one spare entry in the fd index.
        let source = unsafe { depot::raw::Proof::new((&mut self.by_fd, vacant)) };
        let (fd, vacant) = source.admit(hash(raw as usize), |entry| entry.0 == raw);
        let fd = match fd {
            map::Entry::Vacant(fd) => fd,
            map::Entry::Occupied(_) => return Err((slot, Failure::FileOccupied)),
        };
        Ok(Vacancy {
            value: slot,
            index: (raw, hash_key),
            slot: vacant,
            fd,
        })
    }

    fn occupied(&mut self, echo: C::Key, family: read::Family) -> Option<Self::Occupied<'_>> {
        self.by_key(echo.into(), |slot| {
            slot.echo() == echo && slot.family() == family
        })
    }

    fn take(&mut self, id: Key) -> Option<Slot<C>> {
        self.by_key(Slot::<C>::key(id), |slot| slot.id() == id)
            .map(|owner| owner.remove())
    }

    fn remove_fd(
        &mut self,
        raw: fd::RawFd,
        owner: &mut Self::Files,
    ) -> Result<Option<C::Key>, change::Index<<C::Slots as change::raw::Slots>::Index>> {
        let Some(fd) = self
            .by_fd
            .occupied(hash(raw as usize), |entry| entry.0 == raw)
        else {
            return Ok(None);
        };
        let hash_key = fd.get().1;
        // SAFETY: the retained fd entry keeps the primary insertion hash and
        // immutable descriptor. Pair removal preserves this membership; matching
        // the descriptor does not repeat an arbitrary Key conversion.
        let source = unsafe {
            depot::raw::Proof::new((&mut self.slots, fd, hash_key, |slot: &Slot<C>| {
                slot.file().fd() == raw
            }))
        };
        let (slot, fd) = source.member();
        let interest = owner.read(slot.get().file())?;
        let slot = Self::remove(slot, fd, &mut self.resume);
        if let Some(file) = interest {
            file.discard();
        }
        Ok(Some(slot.echo()))
    }

    fn operation(&self, id: Key) -> Option<Slot<C>> {
        self.get(Query::Exact(id)).copied()
    }

    fn resolve(&self, echo: C::Key) -> Option<(Key, Slot<C>)> {
        let slot = self.get(Query::Echo(echo))?;
        Some((slot.id(), *slot))
    }

    fn find(
        &self,
        echo: C::Key,
        family: read::Family,
    ) -> Option<<Slot<C> as registry::Entry>::File> {
        let slot = self.slots.get(hash(echo.into()), |slot| {
            slot.echo() == echo && slot.family() == family
        })?;
        Some(slot.file())
    }

    fn queue_resume(&mut self, id: Key) {
        if let Some(slot) = self.get(Query::Exact(id)) {
            self.enqueue(slot.index(), id);
        }
    }

    fn pop_resume(&mut self) -> Option<Key> {
        self.resume.pop_front()
    }

    fn can_resume(&self) -> bool {
        !self.resume.is_empty()
    }

    fn files(&self) -> impl Iterator<Item = <Slot<C> as registry::Entry>::File> {
        self.slots.values().map(Slot::<C>::file)
    }

    fn clear(&mut self) {
        self.slots.clear();
        self.by_fd.clear();
        while self.resume.pop_front().is_some() {}
    }
}

impl<C: read::Context> Registry<C> {
    fn by_key(
        &mut self,
        key: usize,
        matches: impl Fn(&Slot<C>) -> bool,
    ) -> Option<Occupied<'_, C>> {
        let slot = self.slots.occupied(hash(key), matches)?;
        Some(Occupied {
            slot,
            by_fd: &mut self.by_fd,
            resume: &mut self.resume,
        })
    }

    pub(crate) fn get(&self, query: Query<Slot<C>>) -> Option<&Slot<C>> {
        match query {
            Query::Exact(id) => self
                .slots
                .get(hash(Slot::<C>::key(id)), |slot| slot.id() == id),
            Query::Echo(echo) => self
                .slots
                .get(hash(echo.into()), |slot| slot.echo() == echo),
        }
    }

    pub(crate) fn enqueue(&mut self, index: u32, id: Key) {
        if let Some(entry) = self.resume.vacant_entry(index) {
            entry.push_back(id);
        }
    }

    fn remove(
        slot: map::Found<&mut map::raw::Flat<Slot<C>>>,
        fd: map::Found<&mut map::raw::Flat<(fd::RawFd, u64)>>,
        resume: &mut fifo::List<Key>,
    ) -> Slot<C> {
        fd.remove();
        let slot = slot.remove();
        if let Some(map::Entry::Occupied(entry)) = resume.entry(slot.index())
            && slot.id() == *entry.get()
        {
            entry.clear();
        }
        slot
    }
}
