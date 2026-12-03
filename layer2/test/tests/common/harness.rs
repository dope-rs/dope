use std::time;

use dope_core::driver::settings;

pub const STARTUP_TIMEOUT: time::Duration = time::Duration::from_millis(20);
pub const E2E_DEADLINE: time::Duration = time::Duration::from_secs(2);
pub const CONFIG: settings::Config = settings::Config::new(
    settings::QueueLayout::fixed::<256, 1024>(),
    settings::Schedule::DEFAULT,
    settings::FileSlots::fixed::<0, 16>(),
    settings::Datagram::fixed::<2, 8>().receive(),
    settings::Domain::ONE,
    settings::Progress::Prompt,
);

#[derive(Debug)]
pub struct LateFailure;
