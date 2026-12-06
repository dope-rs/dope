use std::{convert::Infallible, os::fd};

use crate::process::control::{self, Main};
use dope_core::{
    Errno,
    dope_sys::io::socket::record,
    driver::{life::domain, settings},
    executor,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreateError {
    Pair(record::Error),
    Duplicate(Errno),
}

#[derive(Debug)]
pub struct FireError {
    pub trigger: Trigger,
    pub cause: Errno,
}

#[must_use]
pub struct Pair {
    source: Source,
    trigger: Trigger,
}

#[must_use]
pub struct Source {
    pub(crate) event: (fd::OwnedFd, Main),
}

impl fd::AsFd for Source {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        fd::AsFd::as_fd(&self.event.0)
    }
}

#[must_use]
#[derive(Debug)]
pub struct Trigger(Main);

impl Pair {
    pub fn new() -> Result<Self, CreateError> {
        let (main, event) = control::pair().map_err(CreateError::Pair)?;
        let guard = main.duplicate().map_err(CreateError::Duplicate)?;
        Ok(Self {
            source: Source {
                event: (event, guard),
            },
            trigger: Trigger(main),
        })
    }

    pub fn split(self) -> (Source, Trigger) {
        (self.source, self.trigger)
    }

    pub fn run<R>(self, execute: impl FnOnce(Source) -> R) -> R {
        execute(self.source)
    }
}

impl executor::Build for Source {
    type Shutdown = Source;

    fn try_build<'p>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place<Self::Shutdown>,
    ) -> Result<domain::Generation<'p, Self::Shutdown>, executor::Error<'p>> {
        domain::Generation::try_registered(
            config,
            self,
            <Self as executor::Startup>::INTEREST,
            place,
        )
    }
}

impl executor::Startup for Source {
    type Error = Infallible;
    type Target = Infallible;

    fn failed(target: &Self::Target) {
        match *target {}
    }
}

impl Trigger {
    pub fn fire(self) -> Result<(), FireError> {
        match self.0.request() {
            Ok(()) => Ok(()),
            Err(cause) => Err(FireError {
                trigger: self,
                cause,
            }),
        }
    }
}
