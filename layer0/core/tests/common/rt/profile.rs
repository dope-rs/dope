use dope_core::driver::settings;

pub struct Receive;

impl settings::Profile for Receive {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 65_536>();
    const FILES: settings::FileSlots = settings::FileSlots::fixed::<0, 16>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<4096, 8192>();
}

pub struct Minimal;

impl settings::Profile for Minimal {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<8, 8>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<2, 1>();
    const FILES: settings::FileSlots = settings::FileSlots::fixed::<0, 1>();
    const SCHEDULER: settings::Schedule = settings::Schedule::fixed::<0, 0>();
}

pub struct StreamOnly;

impl settings::Profile for StreamOnly {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<2, 1>();
}

pub struct Prompt;

impl settings::Profile for Prompt {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
    const COMPLETION_PROGRESS: settings::Progress = settings::Progress::Prompt;
}

pub struct Batched;

impl settings::Profile for Batched {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
}

pub struct Datagram<const SLOTS: u16, const BYTES: u32>;

impl<const SLOTS: u16, const BYTES: u32> settings::Profile for Datagram<SLOTS, BYTES> {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<256, 1024>();
    const FILES: settings::FileSlots = settings::FileSlots::fixed::<0, 16>();
    const RECEIVE: settings::Receive = settings::Datagram::fixed::<SLOTS, BYTES>().receive();
    const RESIDENT_DOMAINS: settings::Domain = settings::Domain::fixed::<2>();
    const COMPLETION_PROGRESS: settings::Progress = settings::Progress::Prompt;
}

impl Datagram<2, 8> {
    pub fn timers<const N: u32>() -> settings::Config {
        use settings::{Domain, Schedule, demands::slots::Slots};

        let config = settings::Config::for_profile::<Self>().with_domains(Domain::ONE);
        config.set_schedule(Schedule::fixed::<0, 0>().resolve(Schedule::new(
            config.schedule().ready(),
            Slots::fixed::<N>(),
        )))
    }
}
