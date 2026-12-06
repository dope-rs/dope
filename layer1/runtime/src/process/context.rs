use dope_core::executor;
use dope_core::{
    driver::Seed,
    driver::{life::domain, settings},
    platform::{affinity, affinity::Binding},
};

use crate::process::{self, control, gate};

pub struct Context<'run> {
    affinity: Binding,
    seed: Seed,
    shutdown: process::Shutdown<'run>,
}

impl<'run> Context<'run> {
    pub(super) const fn new(bind: Binding, seed: Seed, tx: control::Tx<'run>) -> Self {
        Self {
            affinity: bind,
            seed,
            shutdown: process::Shutdown::new(tx),
        }
    }

    pub fn cpu(&self) -> affinity::Cpu {
        self.affinity.cpu()
    }

    pub fn terminal(&self) -> process::Terminal<'run> {
        self.shutdown.terminal()
    }

    pub(super) fn gated(self) -> (Self, gate::Closed<'run>) {
        let gate = self.shutdown.gate();
        (self, gate)
    }
}

impl<'run> executor::Build for Context<'run> {
    type Shutdown = process::Shutdown<'run>;

    fn try_build<'p>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place<Self::Shutdown>,
    ) -> Result<domain::Generation<'p, Self::Shutdown>, executor::Error<'p>> {
        let terminal = self.terminal();
        domain::Generation::try_registered_seed(
            config,
            self.seed,
            self.shutdown,
            <Self::Shutdown as executor::Startup>::INTEREST,
            place,
        )
        .inspect_err(|_| {
            let _ = terminal.fail();
        })
    }
}
