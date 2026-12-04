use {dope_core::driver::settings, dope_manifold::timing::Policy, o3::base::time::Positive};

pub struct Profile<const MILLIS: u64>;

impl<const MILLIS: u64> settings::Profile for Profile<MILLIS> {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 65_536>();
}

impl<const MILLIS: u64> Policy for Profile<MILLIS> {
    const CONNECT_DEADLINE: Positive = Positive::from_secs::<2>();
    const IDLE_WINDOW: Positive = Positive::from_secs::<2>();
    const SEND_DEADLINE: Positive = Positive::from_millis::<MILLIS>();
}
