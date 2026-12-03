use dope_core::executor;
use std::{mem, os::fd};

use dope_core::driver::{
    Driver,
    life::domain,
    settings,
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

    pub(super) fn attach(
        self,
        next: Result<domain::Generation, executor::Error>,
    ) -> Result<domain::Generation<Self>, executor::Error> {
        let terminal = self.terminal();
        next
            .and_then(|next| {
                next
                    .poll(self, <Self as executor::Startup>::INTEREST)
                    .map_err(executor::Error::from)
            })
            .inspect_err(|_| {
                let _ = terminal.fail();
            })
    }
}

impl executor::Build for Shutdown<'_> {
    type Shutdown = Self;

    fn try_build(
        self,
        config: settings::Config,
    ) -> Result<domain::Generation<Self>, executor::Error> {
        self.attach(
            Driver::try_new(config)
                .map(domain::Generation::new)
                .map_err(executor::Error::from),
        )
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
