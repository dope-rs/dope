use dope_core::driver::settings::{self, claim::Needs, errors};
use dope_manifold::timing::Throughput;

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
}
