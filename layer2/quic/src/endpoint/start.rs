use dope_tls::{aws_lc_rs, rustls};
use o3::store::layout;
use std::fmt;

/// why an endpoint cannot start
#[derive(Debug)]
pub enum Start {
    Memory(layout::Starved),
    Crypto(aws_lc_rs::error::Unspecified),
    /// no ALPN protocol is configured
    Alpn,
    /// the TLS config cannot be used for QUIC
    Tls(rustls::Error),
    /// its purse cannot lend a handshake
    Room,
}

impl fmt::Display for Start {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Memory(_) => f.write_str("no memory for its connections"),
            Self::Crypto(_) => f.write_str("the crypto library rejects a key"),
            Self::Alpn => f.write_str("no ALPN protocol is configured"),
            Self::Tls(rustls::Error::General(why)) => write!(f, "TLS is not fit for QUIC: {why}"),
            Self::Tls(why) => write!(f, "TLS is not fit for QUIC: {why}"),
            Self::Room => f.write_str("the worker has no memory for a single handshake"),
        }
    }
}

impl std::error::Error for Start {}
