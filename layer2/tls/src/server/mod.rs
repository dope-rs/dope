use dope_manifold::log;
use rustls::crypto;
use std::{rc, sync};

pub(crate) mod certs;
pub(crate) mod door;
pub(crate) mod line;

/// TLS settings for incoming connections, and the queue for their handshakes
#[derive(Clone)]
pub struct Server<'d> {
    pub(crate) door: rc::Rc<crate::Door>,
    pub(crate) line: &'d crate::Line<'d>,
}

impl<'d> Server<'d> {
    pub fn new(door: impl Into<crate::Door>, line: &'d crate::Line<'d>) -> Self {
        let door = rc::Rc::new(door.into());
        Self { door, line }
    }

    pub fn provider() -> crypto::CryptoProvider {
        use crate::crypto::packet::provide;
        use rustls::{NamedGroup, crypto::aws_lc_rs::default_provider};
        let mut provider = default_provider();
        // AES-128 before AES-256, in each group of three
        for group in provider.cipher_suites.as_chunks_mut::<3>().0 {
            group.swap(0, 1);
        }
        provider
            .kx_groups
            .retain(|group| group.name() != NamedGroup::secp384r1);
        provide(&mut provider);
        provider
    }

    /// with a `ca`, clients must present a certificate issued by it
    pub fn config<L: log::Log>(
        certs: crate::Certs<L>,
        alpn: &[&[u8]],
        ca: Option<sync::Arc<rustls::RootCertStore>>,
    ) -> Result<crate::Door, crate::Invalid> {
        use rustls::crypto::aws_lc_rs::ALL_KX_GROUPS;
        let certs: sync::Arc<certs::Own<L>> = sync::Arc::new(certs.into());
        let own = Self::provider();
        let mut all = own.clone();
        all.kx_groups = ALL_KX_GROUPS.to_vec();
        let last = Self::with(all, certs.clone(), alpn, ca.clone())?;
        Ok(crate::Door::new(Self::with(own, certs, alpn, ca)?, last))
    }

    fn with<L: log::Log>(
        provider: crypto::CryptoProvider,
        certs: sync::Arc<certs::Own<L>>,
        alpn: &[&[u8]],
        ca: Option<sync::Arc<rustls::RootCertStore>>,
    ) -> Result<rustls::ServerConfig, crate::Invalid> {
        use crate::side::offers;
        let builder = rustls::ServerConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()?;
        let builder = match ca {
            Some(roots) => {
                use rustls::{Error, server::WebPkiClientVerifier};
                let verifier = WebPkiClientVerifier::builder_with_provider(
                    roots,
                    builder.crypto_provider().clone(),
                )
                .build()
                .map_err(|e| Error::Other(rustls::OtherError(sync::Arc::new(e))))?;
                builder.with_client_cert_verifier(verifier)
            }
            None => builder.with_no_client_auth(),
        };
        let mut config = builder.with_cert_resolver(certs);
        config.ignore_client_order = true;
        config.alpn_protocols = offers(alpn);
        Ok(config)
    }
}
