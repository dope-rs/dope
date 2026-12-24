use dope::timer;
use dope_manifold::io::layer::{self, peer};
use rustls::{client, crypto, pki_types};
use std::{marker, path, sync};

/// TLS settings for outgoing connections to one peer; `R` makes the records
pub struct Client<R = crate::Library> {
    pub(crate) config: sync::Arc<rustls::ClientConfig>,
    pub(crate) name: pki_types::ServerName<'static>,
    /// time limit for the handshake
    pub limit: timer::Span,
    /// said in the clear first, and what the peer may answer
    pub ask: Option<peer::Ask>,
    maker: marker::PhantomData<fn() -> R>,
}

impl<R> Clone for Client<R> {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            name: self.name.clone(),
            ..*self
        }
    }
}

impl Client {
    pub fn provider() -> crypto::CryptoProvider {
        use crate::crypto::packet::provide;
        use rustls::{NamedGroup, crypto::aws_lc_rs::default_provider};
        let mut provider = default_provider();
        let groups = &mut provider.kx_groups;
        groups.sort_by_key(|group| group.name() == NamedGroup::secp384r1);
        provide(&mut provider);
        provider
    }

    pub fn config(
        trust: impl Into<crate::Trust>,
        alpn: &[&[u8]],
        identity: Option<(&path::Path, &path::Path)>,
    ) -> Result<rustls::ClientConfig, crate::Invalid> {
        use rustls::ALL_VERSIONS;
        Self::open(ALL_VERSIONS, trust.into(), alpn, identity)
    }

    /// the same for these versions alone
    pub(crate) fn open(
        versions: crate::Versions,
        trust: crate::Trust,
        alpn: &[&[u8]],
        identity: Option<(&path::Path, &path::Path)>,
    ) -> Result<rustls::ClientConfig, crate::Invalid> {
        use crate::side::offers;
        let builder = rustls::ClientConfig::builder_with_provider(Self::provider().into())
            .with_protocol_versions(versions)?;
        let builder = trust.config(builder);
        let mut config = match identity {
            Some((cert, key)) => {
                use crate::trust::pairs::load;
                use rustls::sign::SingleCertAndKey;
                let pair = load(cert, key, builder.crypto_provider())?;
                builder.with_client_cert_resolver(sync::Arc::new(SingleCertAndKey::from(pair)))
            }
            None => builder.with_no_client_auth(),
        };
        config.alpn_protocols = offers(alpn);
        Ok(config)
    }
}

impl<R: layer::Maker<client::UnbufferedClientConnection>> Client<R> {
    pub fn new(mut config: rustls::ClientConfig, name: pki_types::ServerName<'_>) -> Self {
        use crate::side::LIMIT;
        config.enable_early_data = false;
        config.enable_secret_extraction |= R::SECRETS;
        Self {
            config: config.into(),
            name: name.to_owned(),
            limit: LIMIT,
            ask: None,
            maker: marker::PhantomData,
        }
    }
}

impl<R> Client<R> {
    /// the same settings for another peer
    pub fn to(&self, name: pki_types::ServerName<'_>) -> Self {
        Self {
            name: name.to_owned(),
            ..self.clone()
        }
    }
}
