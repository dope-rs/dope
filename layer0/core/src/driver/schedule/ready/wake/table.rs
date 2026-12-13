use std::mem;

use o3::{
    depot::{
        self,
        queue::resident::{self, fifo},
    },
    mem::quota::Admission,
};

use crate::driver::{
    self,
    schedule::{
        app,
        ready::{self, wake, wake::resident::one},
    },
};

/// One wake per exact identity with an active-only FIFO.
pub struct Table<'d>(resident::Table<ready::Retained<'d>, driver::Reference<'d>>);

pub struct Scoped<'scope, 'd>(
    pub(super) resident::Scoped<'scope, ready::Retained<'d>, driver::Reference<'d>>,
);

#[derive(Clone, Copy)]
pub struct Slot<'target, 'd>(resident::Slot<'target, ready::Retained<'d>, driver::Reference<'d>>);

/// Linear ownership of one exact table slot.
pub struct Registration<'target, 'd>(
    resident::Registration<'target, ready::Retained<'d>, driver::Reference<'d>>,
);

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[must_use = "a rejected wake registration must be handled"]
pub enum Error {
    Active { position: wake::Position },
    Draining { position: wake::Position },
    Occupied { position: wake::Position },
}

impl<'d> Table<'d> {
    pub fn try_new(
        driver: driver::Reference<'d>,
        capacity: usize,
    ) -> Result<Self, resident::Error> {
        Ok(Self(resident::Table::try_new(driver, capacity)?))
    }

    pub fn try_slot(&self, position: usize) -> Result<Slot<'_, 'd>, depot::Bounds> {
        Ok(Slot(self.0.try_slot(position)?))
    }

    pub fn drain_one(&self, work: app::Work<'_, 'd>) -> wake::Drain {
        match self.0.drain_one(&work.state.lanes.app) {
            Admission::Empty => wake::Drain::Empty,
            Admission::Exhausted => {
                work.defer();
                wake::Drain::Exhausted
            }
            Admission::Item(target) => {
                target.wake(*self.0.owner());
                wake::Drain::Woke
            }
        }
    }

    pub fn has_waiters(&self) -> bool {
        self.0.has_waiters()
    }

    pub fn begin_drain(&self) {
        self.0.begin_drain();
    }

    pub fn is_draining(&self) -> bool {
        self.0.is_draining()
    }
}

impl<'scope, 'd> Scoped<'scope, 'd> {
    pub fn slot(&self, index: fifo::Compact<'scope>) -> Slot<'_, 'd> {
        Slot(self.0.slot(index))
    }
}

impl<'target, 'd> Slot<'target, 'd> {
    pub fn try_keep(
        self,
        wait: &mut Option<Registration<'target, 'd>>,
        wake: &wake::Address<'d>,
    ) -> Result<(), Error> {
        let key = *wake.key();
        let result = match wait {
            Some(active) => self.0.try_rearm(&active.0, key),
            None => match self.0.try_register(key) {
                Ok(active) => {
                    *wait = Some(Registration(active));
                    Ok(())
                }
                Err(error) => Err(error),
            },
        };
        let position = wake::Position::new(self.0.index());
        match result {
            Ok(()) => Ok(()),
            Err(resident::Conflict::Active) => Err(Error::Active { position }),
            Err(resident::Conflict::Draining) => Err(Error::Draining { position }),
            Err(resident::Conflict::Occupied) => Err(Error::Occupied { position }),
        }
    }

    pub fn wake(self) -> wake::Once {
        one(*self.0.owner(), self.0.take())
    }
}

const _: () = {
    assert!(
        mem::size_of::<Option<Registration<'static, 'static>>>() == 2 * mem::size_of::<usize>()
    );
    assert!(mem::align_of::<Registration<'static, 'static>>() == mem::align_of::<usize>());
};
