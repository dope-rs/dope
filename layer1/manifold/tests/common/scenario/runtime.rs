use dope_core::driver::{
    settings::{self, claim::Needs, errors},
};
use dope_manifold::timing::Throughput;
use dope_runtime::executor;

pub struct Runtime {
    config: settings::Config,
}

impl Runtime {
    pub const fn new(config: settings::Config) -> Self {
        Self { config }
    }

    pub fn throughput() -> Self {
        Self {
            config: settings::Config::for_profile::<Throughput>(),
        }
    }

    pub fn try_for_plan<P: settings::Profile, S: settings::Resource>(
        plan: &S,
    ) -> Result<Self, errors::Claim> {
        let config = Needs::from_tree(plan)?.resolve::<P>()?;
        Ok(Self { config })
    }

    pub fn quic<const SLOTS: u16, const BYTES: u32>() -> Self {
        Self {
            config: settings::Config::new(
                settings::QueueLayout::fixed::<256, 1024>(),
                settings::Schedule::DEFAULT,
                settings::FileSlots::fixed::<0, 16>(),
                settings::Datagram::fixed::<SLOTS, BYTES>().receive(),
                settings::Domain::fixed::<2>(),
                settings::Progress::Prompt,
            ),
        }
    }

    pub const fn config(&self) -> settings::Config {
        self.config
    }

    pub fn run<O: executor::Op<(), ()>>(
        self,
        route: impl Into<dope_core::driver::route::Route>,
        operation: O,
    ) -> O::Output {
        let mut reports = dope_test::reclaim::Reports::new(self.config, [route]);
        let output = dope_test::scope::Driver::new(self.config).run(
            (),
            operation,
            |event| reports.push(event),
            super::case::checked,
        );
        crate::common::manifold::client::assert_reclaimed(&reports);
        output
    }
}
