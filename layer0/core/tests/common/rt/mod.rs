use dope_core::driver::settings;

pub mod profile;
pub mod route;
pub mod thread;

pub fn quic<const SLOTS: u16, const BYTES: u32>() -> settings::Config {
    let receive = settings::Datagram::fixed::<SLOTS, BYTES>();
    settings::Config::new(
        settings::QueueLayout::fixed::<256, 1024>(),
        settings::Schedule::DEFAULT,
        settings::FileSlots::fixed::<0, 16>(),
        receive.receive(),
        settings::Domain::fixed::<2>(),
        settings::Progress::Prompt,
    )
}
