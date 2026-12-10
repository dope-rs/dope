//! Explicit AWS-LC configuration for worker-owned TLS endpoints.

use std::{sync::Arc, time};

use rustls::crypto::{CryptoProvider, aws_lc_rs};
use rustls::pki_types::UnixTime;
use rustls::time_provider::TimeProvider;
use rustls::version::TLS13;
use rustls::{ClientConfig, ConfigBuilder, ConfigSide, NamedGroup, ServerConfig, WantsVerifier};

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
            NamedGroup::X25519 => 0,
            NamedGroup::secp256r1 => 1,
            NamedGroup::secp384r1 => 2,
            _ => 3,
        });
        provider
    }

    fn try_tls13() -> Result<ConfigBuilder<Self, WantsVerifier>, Error>;
}

impl Ext for ClientConfig {
    fn try_tls13() -> Result<ConfigBuilder<Self, WantsVerifier>, Error> {
        Ok(
            Self::builder_with_details(Arc::new(Self::provider()), Arc::new(Time))
                .with_protocol_versions(&[&TLS13])?,
        )
    }
}

impl Ext for ServerConfig {
    fn try_tls13() -> Result<ConfigBuilder<Self, WantsVerifier>, Error> {
        Ok(
            Self::builder_with_details(Arc::new(Self::provider()), Arc::new(Time))
                .with_protocol_versions(&[&TLS13])?,
        )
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
