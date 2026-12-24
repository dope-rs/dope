use rustls::{
    client, compress, crypto,
    pki_types::{self, alg_id},
    server, sign, version,
};
use std::sync;

/// our Ed25519 key, for raw public keys in place of certificates (RFC 7250)
#[derive(Debug)]
pub struct Pin(sync::Arc<sign::CertifiedKey>);

fn broken<E>(_: E) -> rustls::Error {
    rustls::Error::General("Ed25519 key".into())
}

impl Pin {
    /// a key from its seed, and the public key to give to peers
    pub fn new(seed: &[u8; 32]) -> Result<(Self, [u8; 32]), crate::Invalid> {
        use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair as _};
        use rustls::crypto::aws_lc_rs::sign::any_eddsa_type;
        let pair = Ed25519KeyPair::from_seed_unchecked(seed).map_err(broken)?;
        let public = pair.public_key().as_ref();
        let der = pair.to_pkcs8v1().map_err(broken)?;
        let key = any_eddsa_type(&pki_types::PrivatePkcs8KeyDer::from(der.as_ref()))?;
        let leaf = pki_types::CertificateDer::from(
            sign::public_key_to_spki(&alg_id::ED25519, public).to_vec(),
        );
        let pin = Self(sign::CertifiedKey::new(vec![leaf], key).into());
        Ok((pin, *public.as_array().ok_or(()).map_err(broken)?))
    }

    pub fn server(self, peer: Option<[u8; 32]>) -> Result<rustls::ServerConfig, crate::Invalid> {
        use crate::Server;
        use rustls::server::AlwaysResolvesServerRawPublicKeys;
        let builder = rustls::ServerConfig::builder_with_provider(Server::provider().into())
            .with_protocol_versions(&[&version::TLS13])?;
        let builder = match peer {
            Some(key) => {
                let peer = Peer::new(key, builder.crypto_provider());
                builder.with_client_cert_verifier(peer)
            }
            None => builder.with_no_client_auth(),
        };
        let keys = AlwaysResolvesServerRawPublicKeys::new(self.0);
        let mut config = builder.with_cert_resolver(sync::Arc::new(keys));
        config.ignore_client_order = true;
        config.cert_compression_cache = sync::Arc::new(compress::CompressionCache::Disabled);
        Ok(config)
    }

    pub fn client(
        own: Option<Self>,
        peer: [u8; 32],
    ) -> Result<rustls::ClientConfig, crate::Invalid> {
        use crate::Client;
        use rustls::client::{AlwaysResolvesClientRawPublicKeys, Resumption};
        let builder = rustls::ClientConfig::builder_with_provider(Client::provider().into())
            .with_protocol_versions(&[&version::TLS13])?;
        let verifier = Peer::new(peer, builder.crypto_provider());
        let builder = builder
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        let mut config = match own {
            Some(pin) => builder.with_client_cert_resolver(sync::Arc::new(
                AlwaysResolvesClientRawPublicKeys::new(pin.0),
            )),
            None => builder.with_no_client_auth(),
        };
        config.resumption = Resumption::disabled();
        config.cert_compression_cache = sync::Arc::new(compress::CompressionCache::Disabled);
        Ok(config)
    }
}

#[derive(Debug)]
struct Peer {
    spki: pki_types::SubjectPublicKeyInfoDer<'static>,
    known: crypto::WebPkiSupportedAlgorithms,
}

impl Peer {
    const SCHEMES: [rustls::SignatureScheme; 1] = [rustls::SignatureScheme::ED25519];
    const TLS12: Result<client::danger::HandshakeSignatureValid, rustls::Error> = Err(
        rustls::Error::PeerIncompatible(rustls::PeerIncompatible::Tls12NotOffered),
    );

    fn new(key: [u8; 32], provider: &crypto::CryptoProvider) -> sync::Arc<Self> {
        sync::Arc::new(Self {
            spki: sign::public_key_to_spki(&alg_id::ED25519, key),
            known: provider.signature_verification_algorithms,
        })
    }

    fn check(
        &self,
        leaf: &pki_types::CertificateDer<'_>,
        chain: &[pki_types::CertificateDer<'_>],
    ) -> Result<(), rustls::Error> {
        if !chain.is_empty() || leaf.as_ref() != self.spki.as_ref() {
            use rustls::CertificateError;
            return Err(CertificateError::ApplicationVerificationFailure.into());
        }
        Ok(())
    }

    fn verify(
        &self,
        msg: &[u8],
        sig: &rustls::DigitallySignedStruct,
    ) -> Result<client::danger::HandshakeSignatureValid, rustls::Error> {
        use rustls::crypto::verify_tls13_signature_with_raw_key;
        verify_tls13_signature_with_raw_key(msg, &self.spki, sig, &self.known)
    }
}

impl client::danger::ServerCertVerifier for Peer {
    fn verify_server_cert(
        &self,
        leaf: &pki_types::CertificateDer<'_>,
        chain: &[pki_types::CertificateDer<'_>],
        _: &pki_types::ServerName<'_>,
        _: &[u8],
        _: pki_types::UnixTime,
    ) -> Result<client::danger::ServerCertVerified, rustls::Error> {
        self.check(leaf, chain)?;
        Ok(client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<client::danger::HandshakeSignatureValid, rustls::Error> {
        Self::TLS12
    }

    fn verify_tls13_signature(
        &self,
        msg: &[u8],
        _: &pki_types::CertificateDer<'_>,
        sig: &rustls::DigitallySignedStruct,
    ) -> Result<client::danger::HandshakeSignatureValid, rustls::Error> {
        self.verify(msg, sig)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        Self::SCHEMES.to_vec()
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

impl server::danger::ClientCertVerifier for Peer {
    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        leaf: &pki_types::CertificateDer<'_>,
        chain: &[pki_types::CertificateDer<'_>],
        _: pki_types::UnixTime,
    ) -> Result<server::danger::ClientCertVerified, rustls::Error> {
        self.check(leaf, chain)?;
        Ok(server::danger::ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<client::danger::HandshakeSignatureValid, rustls::Error> {
        Self::TLS12
    }

    fn verify_tls13_signature(
        &self,
        msg: &[u8],
        _: &pki_types::CertificateDer<'_>,
        sig: &rustls::DigitallySignedStruct,
    ) -> Result<client::danger::HandshakeSignatureValid, rustls::Error> {
        self.verify(msg, sig)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        Self::SCHEMES.to_vec()
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}
