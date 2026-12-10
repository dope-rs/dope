use dope_core::{dope_sys::engine::register::Interest, executor};
use std::{mem, os::fd};

use dope_core::{
    Errno,
    driver::{Seed, life::domain, settings},
};

use crate::process::{control, failure::bus, gate};

/// Shutdown source borrowed from the exact process run that owns this worker.
///
/// A proof issued by the standalone shutdown API cannot be retagged as a
/// production process proof.
pub struct Shutdown<'run> {
    pub(in crate::process) source: control::Tx<'run>,
}

impl<'run> Shutdown<'run> {
    pub(super) const fn new(tx: control::Tx<'run>) -> Self {
        Self { source: tx }
    }

    pub(super) fn gate(&self) -> gate::Closed<'run> {
        gate::Closed::new(self.source)
    }

    pub fn control(&self) -> control::Control<'_> {
        control::Control::new(self.source.as_fd())
    }

    pub fn terminal(&self) -> crate::process::Terminal<'run> {
        crate::process::Terminal {
            source: self.source,
        }
    }

    pub(super) fn try_bind<'p>(
        self,
        config: settings::Config,
        seed: impl TryInto<Seed, Error: Into<Errno>>,
        place: &'p mut domain::Place<Self>,
    ) -> Result<domain::Generation<'p, Self>, executor::Error<'p>> {
        let terminal = self.terminal();
        let built = domain::Generation::try_bind(config, seed, self, Interest::Readable, place);
        if built.is_err() {
            let _ = terminal.fail();
        }
        built
    }
}

impl executor::Build for Shutdown<'_> {
    type Shutdown = Self;

    fn try_build<'p>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place<Self::Shutdown>,
    ) -> Result<domain::Generation<'p, Self>, executor::Error<'p>> {
        self.try_bind(config, (), place)
    }
}

impl fd::AsFd for Shutdown<'_> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.source.as_fd()
    }
}

impl executor::Startup for Shutdown<'_> {
    type Error = bus::Fault;
    type Target = Self;

    fn target(&self) -> Option<&Self::Target> {
        Some(self)
    }

    fn installed(&self) -> Result<(), Self::Error> {
        self.source.installed()
    }

    fn failed(target: &Self::Target) {
        let _ = target.terminal().fail();
    }
}

const _: () = {
    assert!(mem::size_of::<Shutdown<'static>>() == mem::size_of::<control::Tx<'static>>());
    assert!(mem::align_of::<Shutdown<'static>>() == mem::align_of::<control::Tx<'static>>());
};
