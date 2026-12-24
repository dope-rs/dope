use crate::{endpoint, tls};
use dope_tls::rustls;
use std::sync;

/// how a peer is dialled: a TLS config that is fit for QUIC
#[derive(Clone)]
pub struct Caller(pub(super) tls::Fit<sync::Arc<rustls::ClientConfig>>);

impl TryFrom<rustls::ClientConfig> for Caller {
    type Error = endpoint::Start;

    fn try_from(tls: rustls::ClientConfig) -> Result<Self, endpoint::Start> {
        if tls.alpn_protocols.is_empty() {
            return Err(endpoint::Start::Alpn);
        }
        tls.try_into().map(Self).map_err(endpoint::Start::Tls)
    }
}
