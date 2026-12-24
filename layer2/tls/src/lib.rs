mod client;
mod conn;
mod crypto;
mod invalid;
mod library;
mod plug;
mod server;
mod side;
mod trust;
mod wire;

pub use client::Client;
pub(crate) use conn::Conn;
pub use invalid::Invalid;
pub use library::Library;
pub use plug::rustls::Rustls;
pub use rustls;
pub use server::{Server, certs::Certs, door::Door, line::Line};
pub(crate) use side::Side;
pub use trust::{Trust, pin::Pin};
pub use wire::{Wire, error::Error};

/// versions of TLS that a handshake offers
pub(crate) type Versions = &'static [&'static rustls::SupportedProtocolVersion];
