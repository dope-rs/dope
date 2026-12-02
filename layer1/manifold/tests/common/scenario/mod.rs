use dope_core::driver::settings;

pub mod app;
pub mod case;
pub mod ports;
mod runtime;
pub use runtime::Runtime;

pub fn quic<const SLOTS: u16, const BYTES: u32>() -> settings::Config {
    settings::Config::new(
        settings::QueueLayout::fixed::<256, 1024>(),
        settings::Schedule::DEFAULT,
        settings::FileSlots::fixed::<0, 16>(),
        settings::Datagram::fixed::<SLOTS, BYTES>().receive(),
        settings::Domain::fixed::<2>(),
        settings::Progress::Prompt,
    )
}
