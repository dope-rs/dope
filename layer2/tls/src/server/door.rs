use crate::{server, side};
use dope_manifold::log;
use rustls::crypto;
use std::{marker, rc, sync};

/// server configs of one worker: the preferred groups, then all for a client that shares none of them
///
/// ```compile_fail,E0277
/// fn start(door: dope_tls::Door) {
///     std::thread::spawn(move || drop(door));
/// }
/// ```
///
/// ```
/// fn start(certs: dope_tls::Certs<()>) {
///     std::thread::spawn(move || {
///         let door = dope_tls::Server::config(certs, &[b"h2"], None);
///         drop(door);
///     });
/// }
/// ```
pub struct Door {
    pub(crate) first: sync::Arc<rustls::ServerConfig>,
    last: Option<sync::Arc<rustls::ServerConfig>>,
    home: marker::PhantomData<rc::Rc<()>>,
}

fn build<L: log::Log>(
    (provider, versions): (crypto::CryptoProvider, crate::Versions),
    certs: sync::Arc<server::certs::Own<L>>,
    alpn: &[&[u8]],
    ca: Option<sync::Arc<rustls::RootCertStore>>,
) -> Result<rustls::ServerConfig, crate::Invalid> {
    let builder = rustls::ServerConfig::builder_with_provider(provider.into())
        .with_protocol_versions(versions)?;
    let builder = match ca {
        Some(roots) => {
            use rustls::server::WebPkiClientVerifier;
            let provider = builder.crypto_provider().clone();
            let verifier = WebPkiClientVerifier::builder_with_provider(roots, provider)
                .build()
                .map_err(|e| rustls::Error::Other(rustls::OtherError(sync::Arc::new(e))))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = builder.with_cert_resolver(certs);
    config.ignore_client_order = true;
    config.alpn_protocols = side::offers(alpn);
    Ok(config)
}

fn offer(config: &rustls::ServerConfig, alpn: &[&[u8]]) -> sync::Arc<rustls::ServerConfig> {
    let mut config = config.clone();
    config.alpn_protocols = side::offers(alpn);
    config.into()
}

impl Door {
    /// with a `ca`, clients must present a certificate issued by it
    pub(crate) fn open<L: log::Log>(
        versions: crate::Versions,
        certs: crate::Certs<L>,
        alpn: &[&[u8]],
        ca: Option<sync::Arc<rustls::RootCertStore>>,
    ) -> Result<Self, crate::Invalid> {
        use crate::Server;
        use rustls::crypto::aws_lc_rs::ALL_KX_GROUPS;
        let certs: sync::Arc<server::certs::Own<L>> = sync::Arc::new(certs.into());
        let own = Server::provider();
        let mut all = own.clone();
        all.kx_groups = ALL_KX_GROUPS.to_vec();
        let last = build((all, versions), certs.clone(), alpn, ca.clone())?;
        let first = build((own, versions), certs, alpn, ca)?;
        Ok(Self {
            last: Some(Self::from(last).first),
            ..first.into()
        })
    }

    /// the same certificates for other protocols
    pub fn offer(&self, alpn: &[&[u8]]) -> Self {
        Self {
            first: offer(&self.first, alpn),
            last: self.last.as_ref().map(|last| offer(last, alpn)),
            home: marker::PhantomData,
        }
    }

    /// lets rustls hand out the secrets of its connections
    pub(crate) fn tells(&mut self) {
        for config in [&mut self.first].into_iter().chain(&mut self.last) {
            sync::Arc::make_mut(config).enable_secret_extraction = true;
        }
    }

    /// the config to retry a failed hello with, if there is one
    pub fn again(&self, cause: &rustls::Error) -> Option<&sync::Arc<rustls::ServerConfig>> {
        use rustls::PeerIncompatible;
        match cause {
            rustls::Error::PeerIncompatible(PeerIncompatible::NoKxGroupsInCommon) => {
                self.last.as_ref()
            }
            _ => None,
        }
    }
}

/// the config tried first
impl AsRef<sync::Arc<rustls::ServerConfig>> for Door {
    fn as_ref(&self) -> &sync::Arc<rustls::ServerConfig> {
        &self.first
    }
}

/// a single config, without tickets or session resumption
impl From<rustls::ServerConfig> for Door {
    fn from(mut config: rustls::ServerConfig) -> Self {
        use rustls::server::NoServerSessionStorage;
        config.session_storage = sync::Arc::new(NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        config.max_early_data_size = 0;
        config.send_half_rtt_data = false;
        Self {
            first: config.into(),
            last: None,
            home: marker::PhantomData,
        }
    }
}
