use dope_manifold::io::layer::peer;
use rustls::{
    client::{self, danger},
    crypto, pki_types,
};
use std::{path, sync};

pub(crate) mod pairs;
pub(crate) mod pin;
mod roots;

/// what a client verifies in the server's certificate
pub enum Trust {
    /// chain and name
    Full(sync::Arc<rustls::RootCertStore>),
    /// the chain only
    Chain(sync::Arc<rustls::RootCertStore>),
    /// nothing: any server is accepted
    Any,
}

#[derive(Debug)]
struct Loose {
    roots: Option<sync::Arc<rustls::RootCertStore>>,
    known: crypto::WebPkiSupportedAlgorithms,
}

impl From<sync::Arc<rustls::RootCertStore>> for Trust {
    fn from(roots: sync::Arc<rustls::RootCertStore>) -> Self {
        Self::Full(roots)
    }
}

impl TryFrom<&peer::Trust<'_>> for Trust {
    type Error = crate::Invalid;

    fn try_from(trust: &peer::Trust<'_>) -> Result<Self, crate::Invalid> {
        let (peer::Trust::Full(roots) | peer::Trust::Chain(roots)) = trust else {
            return Ok(Self::Any);
        };
        use dope_manifold::io::layer::peer::Roots;
        let roots = match *roots {
            Roots::Public(more) => Self::public(more)?,
            Roots::Own(file) => Self::roots(Some(file))?,
        };
        Ok(match trust {
            peer::Trust::Full(_) => Self::Full(roots),
            _ => Self::Chain(roots),
        })
    }
}

impl Trust {
    /// the public roots, plus those in `ca`
    pub fn public(
        ca: Option<&path::Path>,
    ) -> Result<sync::Arc<rustls::RootCertStore>, crate::Invalid> {
        use webpki_roots::TLS_SERVER_ROOTS;
        let mut store = TLS_SERVER_ROOTS.iter().cloned().collect();
        if let Some(file) = ca {
            roots::add(&mut store, file)?;
        }
        Ok(store.into())
    }

    /// only the roots in `ca`, or the public ones without it
    pub fn roots(
        ca: Option<&path::Path>,
    ) -> Result<sync::Arc<rustls::RootCertStore>, crate::Invalid> {
        let Some(file) = ca else {
            return Self::public(None);
        };
        let mut store = rustls::RootCertStore::empty();
        roots::add(&mut store, file)?;
        Ok(store.into())
    }

    pub(crate) fn config(
        self,
        builder: rustls::ConfigBuilder<rustls::ClientConfig, rustls::WantsVerifier>,
    ) -> rustls::ConfigBuilder<rustls::ClientConfig, client::WantsClientCert> {
        let roots = match self {
            Self::Full(roots) => return builder.with_root_certificates(roots),
            Self::Chain(roots) => Some(roots),
            Self::Any => None,
        };
        let known = builder.crypto_provider().signature_verification_algorithms;
        builder
            .dangerous()
            .with_custom_certificate_verifier(sync::Arc::new(Loose { roots, known }))
    }
}

impl danger::ServerCertVerifier for Loose {
    fn verify_server_cert(
        &self,
        leaf: &pki_types::CertificateDer<'_>,
        chain: &[pki_types::CertificateDer<'_>],
        _: &pki_types::ServerName<'_>,
        _: &[u8],
        now: pki_types::UnixTime,
    ) -> Result<danger::ServerCertVerified, rustls::Error> {
        if let Some(roots) = &self.roots {
            use rustls::{
                client::verify_server_cert_signed_by_trust_anchor, server::ParsedCertificate,
            };
            let leaf = ParsedCertificate::try_from(leaf)?;
            verify_server_cert_signed_by_trust_anchor(&leaf, roots, chain, now, self.known.all)?;
        }
        Ok(danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        leaf: &pki_types::CertificateDer<'_>,
        signed: &rustls::DigitallySignedStruct,
    ) -> Result<danger::HandshakeSignatureValid, rustls::Error> {
        use rustls::crypto::verify_tls12_signature;
        verify_tls12_signature(message, leaf, signed, &self.known)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        leaf: &pki_types::CertificateDer<'_>,
        signed: &rustls::DigitallySignedStruct,
    ) -> Result<danger::HandshakeSignatureValid, rustls::Error> {
        use rustls::crypto::verify_tls13_signature;
        verify_tls13_signature(message, leaf, signed, &self.known)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.known.supported_schemes()
    }
}
