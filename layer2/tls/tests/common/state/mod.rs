use dope::core::driver::settings;
use rustls::pki_types::ServerName;

pub const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 512>();

pub(crate) fn name<'a>() -> ServerName<'a> {
    match ServerName::try_from("example.com") {
        Ok(name) => name,
        Err(_) => unreachable!("hostname"),
    }
}

pub(crate) const SEED: [u8; 32] = [0x3c; 32];

pub mod certs;
