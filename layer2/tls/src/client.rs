use crate::wire;
use dope::timer;
use rustls::{crypto, pki_types};
use std::{path, sync};

/// TLS settings for outgoing connections to one peer
#[derive(Clone)]
pub struct Client {
    pub(crate) config: sync::Arc<rustls::ClientConfig>,
    pub(crate) name: pki_types::ServerName<'static>,
    /// time limit for the handshake
    pub limit: timer::Span,
    pub(crate) ask: Option<wire::ask::Ask>,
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
        use crate::side::offers;
        let builder = rustls::ClientConfig::builder_with_provider(Self::provider().into())
            .with_safe_default_protocol_versions()?;
        let builder = trust.into().config(builder);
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

    pub fn new(mut config: rustls::ClientConfig, name: pki_types::ServerName<'_>) -> Self {
        use crate::side::LIMIT;
        config.enable_early_data = false;
        config.enable_secret_extraction = true;
        Self {
            config: config.into(),
            name: name.to_owned(),
            limit: LIMIT,
            ask: None,
        }
    }

    /// sends `ask` in the clear first; TLS starts on the answer `yes`, `no` stays in the clear
    pub fn after(self, ask: &'static [u8], yes: u8, no: Option<u8>) -> Self {
        Self {
            ask: Some(wire::ask::Ask {
                words: ask,
                yes,
                no,
            }),
            ..self
        }
    }

    /// the same settings for another peer
    pub fn to(&self, name: pki_types::ServerName<'_>) -> Self {
        Self {
            name: name.to_owned(),
            ..self.clone()
        }
    }
}
