use dope_tls::config::Ext as _;
use rustls::{ClientConfig, RootCertStore, pki_types::UnixTime, time_provider::TimeProvider};
use std::{sync::Arc, time::Duration};

#[derive(Debug)]
pub struct Clock(pub Option<UnixTime>);

impl Clock {
    pub const VALID: Self = Self(Some(UnixTime::since_unix_epoch(Duration::from_secs(
        1_735_689_600,
    ))));

    pub fn client(
        self: Arc<Self>,
        roots: Arc<RootCertStore>,
    ) -> Result<ClientConfig, dope_tls::Error> {
        let mut config = ClientConfig::try_tls13()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.time_provider = self;
        Ok(config)
    }
}

impl TimeProvider for Clock {
    fn current_time(&self) -> Option<UnixTime> {
        self.0
    }
}
