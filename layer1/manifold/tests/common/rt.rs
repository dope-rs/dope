use dope_core::driver::settings;

pub fn throughput() -> settings::Config {
    settings::Config::for_profile::<Profile>()
}

struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<4096, 65_536>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<1024, { 64 * 1024 }>();
}
