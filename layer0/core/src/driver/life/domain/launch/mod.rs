use std::{convert::Infallible, marker::PhantomData, num::NonZero};

use dope_sys::{io::reactor::event, thread};
use o3::{
    alloc,
    base::cell::region,
    buffer::{resident::Domain, storage::provided},
    mem::slot,
};

use crate::{
    driver::{
        life,
        life::domain::{self, sealed::Retired},
        settings,
    },
    executor::{self, drive, session},
};

mod sealed;

type Owners<'p> = (
    slot::Occupied<'p, crate::Engine>,
    Retired<'p>,
    thread::raw::Ended,
);

pub(crate) struct Joined<'p>(Owners<'p>);

impl<'p> Joined<'p> {
    pub(crate) fn into_parts(self) -> Owners<'p> {
        self.0
    }
}

/// Storage borrowed exclusively by one native issuer until its join.
pub struct Stores<I, A> {
    arena: A,
    domain: Domain,
    input: PhantomData<fn(I) -> I>,
}

impl Stores<(), ()> {
    pub const fn empty() -> Self {
        Self {
            arena: (),
            domain: Domain::new(),
            input: PhantomData,
        }
    }
}

impl<I> Stores<I, provided::raw::Arena<I>> {
    pub fn try_new(count: NonZero<u32>) -> Result<Self, alloc::Error> {
        Ok(Self {
            arena: provided::raw::Arena::try_allocate(count)?.initialize(()),
            domain: Domain::new(),
            input: PhantomData,
        })
    }
}

/// All access to an installed generation ends with its entry.
pub struct Stage<'a, 'd, A: provided::Arenas, Report> {
    pub roots: provided::Roots<'d, A>,
    pub issuer: &'a mut Issuer<'d, Report>,
    pub domain: &'d mut Domain,
    pub seed: region::Seed<'d, ((), ())>,
}

pub struct Issuer<'d, Report>(Result<life::Core<'d, 'd, (), Report>, life::Failure>);

impl<'d, Report> Issuer<'d, Report> {
    pub fn active(&mut self) -> Result<&mut life::Core<'d, 'd, (), Report>, life::Failure> {
        self.0.as_mut().map_err(|cause| *cause)
    }
}

impl<'d, Report: event::Report<Event = crate::Reported>> Issuer<'d, Report> {
    pub fn quiesce(&mut self) -> Result<(), life::Failure> {
        let result = self.active()?.try_quiesce();
        if let Err(cause) = result {
            self.0 = Err(cause);
        }
        result
    }

    pub fn run<R>(
        &mut self,
        run: impl for<'app> FnOnce(&mut session::App<'app, 'd, 'd, (), Report>) -> R,
    ) -> Result<R, session::Error<R>> {
        let core = self.active().map_err(|_cause| drive::Error::Retired)?;
        let (output, failure) = session::run_empty(core, run);
        if let Some(cause) = failure {
            self.0 = Err(cause);
        }
        output
    }
}

/// Thread creation returns its input. An issuer that failed to install
/// returns the entry's resolution of the startup error.
#[derive(Debug)]
pub enum Error<I, R> {
    Thread { cause: thread::Error, input: I },
    Refused(R),
}

type Outcome<T> = Result<T, domain::Error<Infallible, T, (), life::Failure>>;
type Start<'a, 'd, A, Report> = Result<Stage<'a, 'd, A, Report>, executor::Error<'d>>;

impl<I: Send, A: provided::Arenas> Stores<I, A> {
    pub fn launch<R: Send, Report>(
        &mut self,
        stack: NonZero<usize>,
        config: settings::Config,
        input: I,
        entry: impl for<'a, 'd> FnOnce(I, Start<'a, 'd, A, Report>) -> R + Send,
    ) -> Result<Outcome<R>, Error<I, R>>
    where
        Report: Default + event::Report<Event = crate::Reported>,
    {
        let mut place = domain::Place::default();
        sealed::spawn(self, &mut place, stack, config, input, entry)
    }
}
