//! Explicit AWS-LC configuration for worker-owned TLS endpoints.

use std::{sync::Arc, time};

use rustls::crypto::{CryptoProvider, aws_lc_rs};
use rustls::pki_types::UnixTime;
use rustls::time_provider::TimeProvider;
use rustls::version::TLS13;
use rustls::{
    ClientConfig, ConfigBuilder, ConfigSide, NamedGroup, ServerConfig, WantsVerifier, WantsVersions,
};

use crate::Error;

pub mod keys;

/// Starts native configurations with explicit TLS 1.3 cryptography and checked system time.
pub trait Ext: ConfigSide + Sized {
    /// Explicit TLS 1.3 cryptography with stable feature-independent ordering.
    fn provider() -> CryptoProvider {
        let mut provider = aws_lc_rs::default_provider();
        provider
            .cipher_suites
            .retain(|suite| suite.tls13().is_some());
        provider.kx_groups.sort_by_key(|group| match group.name() {
            NamedGroup::X25519MLKEM768 => 0,
            NamedGroup::X25519 => 1,
            NamedGroup::secp256r1 => 2,
            NamedGroup::secp384r1 => 3,
            _ => 4,
        });
        provider
    }

    fn try_tls13() -> Result<ConfigBuilder<Self, WantsVerifier>, Error>;
}

impl<S: Start> Ext for S {
    fn try_tls13() -> Result<ConfigBuilder<Self, WantsVerifier>, Error> {
        Self::start(Arc::new(Self::provider()), Arc::new(Time))
            .with_protocol_versions(&[&TLS13])
            .map_err(Error::from)
    }
}

trait Start: ConfigSide + Sized {
    fn start(provider: Arc<CryptoProvider>, time: Arc<Time>) -> ConfigBuilder<Self, WantsVersions>;
}

impl Start for ClientConfig {
    fn start(provider: Arc<CryptoProvider>, time: Arc<Time>) -> ConfigBuilder<Self, WantsVersions> {
        Self::builder_with_details(provider, time)
    }
}

impl Start for ServerConfig {
    fn start(provider: Arc<CryptoProvider>, time: Arc<Time>) -> ConfigBuilder<Self, WantsVersions> {
        Self::builder_with_details(provider, time)
    }
}

#[derive(Debug)]
struct Time;

impl TimeProvider for Time {
    fn current_time(&self) -> Option<UnixTime> {
        let elapsed = time::SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .ok()?;
        Some(UnixTime::since_unix_epoch(elapsed))
    }
}
