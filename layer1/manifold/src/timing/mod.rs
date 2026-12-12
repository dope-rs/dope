use dope_core::driver::{
    route::Identity,
    settings::{self, claim, errors},
};
use o3::base::time::Positive;
use std::marker::PhantomData;

pub mod interval;
pub(crate) mod timer;
pub mod watchdog;

/// Startup resources for a timer route.
pub struct TimerLayout<ID: Identity>(PhantomData<fn() -> ID>);

impl<ID: Identity> TimerLayout<ID> {
    pub const NEW: Self = Self(PhantomData);
}

impl<ID: Identity> settings::Resource for TimerLayout<ID> {
    type Domains = ();

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(
            claim::Claim::new(settings::Routes::singleton::<ID>())
                .schedule(settings::Schedule::fixed::<1, 1>()),
        )
    }
}

pub trait Policy {
    const CONNECT_DEADLINE: Positive;
    const IDLE_WINDOW: Positive;
    const SEND_DEADLINE: Positive;
}

/// Balanced defaults suitable for general production services.
pub struct Balanced;

impl settings::Profile for Balanced {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<8192, 65_536>();
    const FILES: settings::FileSlots = settings::FileSlots::fixed::<0, 1024>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<1024, 8192>();
}

impl Policy for Balanced {
    const CONNECT_DEADLINE: Positive = Positive::from_secs::<5>();
    const IDLE_WINDOW: Positive = Positive::from_secs::<30>();
    const SEND_DEADLINE: Positive = Positive::from_secs::<5>();
}

/// Favors sustained throughput and larger transfer batches.
pub struct Throughput;

impl settings::Profile for Throughput {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<4096, 65_536>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<1024, { 64 * 1024 }>();
}

impl Policy for Throughput {
    const CONNECT_DEADLINE: Positive = Positive::from_secs::<30>();
    const IDLE_WINDOW: Positive = Positive::from_secs::<60>();
    const SEND_DEADLINE: Positive = Positive::from_secs::<30>();
}
