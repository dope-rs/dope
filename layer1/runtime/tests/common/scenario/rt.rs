use dope_core::driver::settings;

pub const THROUGHPUT: settings::Config = settings::Config::for_profile::<Profile>();
pub const QUIC: settings::Config = settings::Config::new(
    settings::QueueLayout::fixed::<256, 1024>(),
    settings::Schedule::DEFAULT,
    settings::FileSlots::fixed::<0, 16>(),
    settings::Datagram::fixed::<2, 8>().receive(),
    settings::Domain::fixed::<2>(),
    settings::Progress::Prompt,
);

struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<4096, 65_536>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<1024, { 64 * 1024 }>();
}
