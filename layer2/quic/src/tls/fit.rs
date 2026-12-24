use dope_tls::rustls::{self, quic};
use std::sync;

/// a TLS config that has made a QUIC connection, and its suite for Initial packets
#[derive(Clone)]
pub(crate) struct Fit<T> {
    pub(super) tls: T,
    pub(super) suite: quic::Suite,
}

impl TryFrom<dope_tls::Door> for Fit<dope_tls::Door> {
    type Error = rustls::Error;

    fn try_from(tls: dope_tls::Door) -> Result<Self, rustls::Error> {
        use dope_tls::rustls::PeerIncompatible;
        use std::iter::once;
        let suite = tls.as_ref().quic_initial_suite()?;
        let cause = PeerIncompatible::NoKxGroupsInCommon.into();
        for config in once(tls.as_ref()).chain(tls.again(&cause)) {
            quic::ServerConnection::new(sync::Arc::clone(config), quic::Version::V1, Vec::new())?;
        }
        Ok(Self { tls, suite })
    }
}

impl TryFrom<rustls::ClientConfig> for Fit<sync::Arc<rustls::ClientConfig>> {
    type Error = rustls::Error;

    fn try_from(config: rustls::ClientConfig) -> Result<Self, rustls::Error> {
        use dope_tls::rustls::pki_types::ServerName;
        use std::net::Ipv4Addr;
        let tls = sync::Arc::new(config);
        let suite = tls.check_quic()?;
        let name = ServerName::IpAddress(Ipv4Addr::LOCALHOST.into());
        let version = quic::Version::V1;
        quic::ClientConnection::new(sync::Arc::clone(&tls), version, name, Vec::new())?;
        Ok(Self { tls, suite })
    }
}
