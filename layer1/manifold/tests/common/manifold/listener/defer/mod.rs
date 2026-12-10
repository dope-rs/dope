use dope_core::driver::settings;
use dope_manifold::timing;
use o3::base::time::Positive;

pub mod blocked;
pub mod preamble;
pub mod script;

pub struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<4096, 65_536>();
}

impl timing::Policy for Profile {
    const CONNECT_DEADLINE: Positive = Positive::from_secs::<2>();
    const IDLE_WINDOW: Positive = Positive::from_secs::<5>();
    const SEND_DEADLINE: Positive = Positive::from_millis::<100>();
}
