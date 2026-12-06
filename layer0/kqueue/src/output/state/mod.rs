mod sealed;

use std::{mem, os::fd};

use dope_sys::{io::reactor::retry, table::change::Id as _};
use o3::{
    alloc,
    depot::map::{self, Found, Plan},
};

use crate::store::hash;

pub struct State<E: retry::Entry> {
    by_target: map::raw::Flat<(usize, E::Record)>,
    by_fd: map::raw::Flat<(usize, E::Target)>,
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
        const {
            assert!(
                mem::size_of::<Self>()
                    == mem::size_of::<map::raw::Flat<(usize, E::Record)>>()
                        + mem::size_of::<map::raw::Flat<(usize, E::Target)>>()
            );
        }
        Ok(Self {
            by_target: map::raw::Flat::try_new(plan)?,
            by_fd: map::raw::Flat::try_new(plan)?,
        })
    }

    fn vacancy(&mut self, pending: E) -> Result<Self::Vacancy<'_>, E> {
        let key = pending.target().into();
        sealed::reserve(self, pending, key)
    }

    fn occupied(&mut self, target: E::Target) -> Option<Self::Occupied<'_>> {
        let key = target.into();
        let task = self.by_target.occupied(hash(key), |entry| entry.0 == key)?;
        let raw = E::file(&task.get().1).fd() as usize;
        let fd = self.by_fd.occupied(hash(raw), |entry| entry.0 == raw)?;
        if fd.get().1 != target {
            return None;
        }
        Some(Removal::<E> { task, fd })
    }

    fn occupied_fd(&mut self, raw: fd::RawFd) -> Option<Self::Occupied<'_>> {
        let key = raw as usize;
        let fd = self.by_fd.occupied(hash(key), |entry| entry.0 == key)?;
        let key = fd.get().1.into();
        let task = self.by_target.occupied(hash(key), |entry| entry.0 == key)?;
        if E::file(&task.get().1).fd() != raw {
            return None;
        }
        Some(Removal::<E> { task, fd })
    }

    fn files(&self) -> impl Iterator<Item = E::File> {
        self.by_target.values().map(|entry| E::file(&entry.1))
    }

    fn first(&self) -> Option<E::Target> {
        self.by_fd.values().next().map(|entry| entry.1)
    }

    fn clear(&mut self) {
        self.by_target.clear();
        self.by_fd.clear();
    }
}

pub struct Removal<'a, E: retry::Entry> {
    task: Found<&'a mut map::raw::Flat<(usize, E::Record)>>,
    fd: Found<&'a mut map::raw::Flat<(usize, E::Target)>>,
}

impl<E: retry::Entry> retry::Occupied for Removal<'_, E> {
    type Entry = E;

    fn record(&self) -> &E::Record {
        &self.task.get().1
    }

    fn remove(self) -> E {
        let (_, target) = self.fd.remove();
        E::from_parts(target, self.task.remove().1)
    }
}

pub struct Vacancy<'a, E: retry::Entry> {
    pending: E,
    task: Reserved<'a, E::Record>,
    fd: Reserved<'a, E::Target>,
}

/// The retained index key and its exact exclusively borrowed insertion slot.
type Reserved<'a, V> = (usize, map::Vacancy<&'a mut map::raw::Flat<(usize, V)>, u64>);

impl<E: retry::Entry> retry::Vacancy for Vacancy<'_, E> {
    fn commit(self) {
        let (target, record) = self.pending.into_parts();
        let (key, task) = self.task;
        let (raw, fd) = self.fd;
        task.insert((key, record));
        fd.insert((raw, target));
    }
}
