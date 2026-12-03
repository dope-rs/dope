use dope_core::executor;
use dope_core::{
    driver::{
        Driver,
        life::domain,
        settings,
    },
    platform::{affinity, affinity::Binding},
    driver::Seed,
};

use crate::process::{self, gate, control};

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

    fn try_build(
        self,
        config: settings::Config,
    ) -> Result<domain::Generation<Self::Shutdown>, executor::Error> {
        self.shutdown.attach(
            Driver::try_seed(config, self.seed)
                .map(domain::Generation::new)
                .map_err(executor::Error::from),
        )
    }
}
