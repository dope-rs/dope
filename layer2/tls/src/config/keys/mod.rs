//! Pinned Ed25519 raw public keys for worker-owned TLS configurations.

use std::sync::Arc;

use o3::alloc::Global;
use o3::base::marker::ThreadBound;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{AlwaysResolvesClientRawPublicKeys, Resumption};
use rustls::compress::CompressionCache;
use rustls::crypto::{WebPkiSupportedAlgorithms, verify_tls13_signature_with_raw_key};
use rustls::pki_types::{CertificateDer, ServerName, SubjectPublicKeyInfoDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{AlwaysResolvesServerRawPublicKeys, NoServerSessionStorage};
use rustls::sign::CertifiedKey;
use rustls::{
    CertificateError, ClientConfig, ConfigBuilder, ConfigSide, DigitallySignedStruct,
    DistinguishedName, Error, PeerIncompatible, ServerConfig, SignatureScheme, WantsVerifier,
};

use crate::config::Ext as _;

mod sealed;

/// RFC 8410 Ed25519 SubjectPublicKeyInfo prefix.
const SPKI: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];
/// An admitted signing identity confined to its constructing worker.
#[derive(Debug)]
pub struct Identity {
    key: Arc<CertifiedKey>,
    public_key: [u8; 32],
    _thread: ThreadBound,
}

impl Identity {
    /// Loads an Ed25519 seed through AWS-LC.
    pub fn from_seed(seed: &[u8; 32]) -> Result<Self, crate::Error> {
        let (key, public) = sealed::try_load(seed)?;
        let mut cert: Box<[u8]> = Global.try_box([0; SPKI.len() + 32])?;
        cert[..SPKI.len()].copy_from_slice(&SPKI);
        cert[SPKI.len()..].copy_from_slice(&public);
        let cert = CertificateDer::from(cert.into_vec());
        let certs: Box<[_]> = Global.try_box([cert])?;
        let key = Arc::new(CertifiedKey::new(certs.into_vec(), key));
        Ok(Self {
            key,
            public_key: public,
            _thread: ThreadBound::NEW,
        })
    }

    /// Derives the public key without constructing a TLS certificate owner.
    pub fn try_public(seed: &[u8; 32]) -> Result<[u8; 32], crate::Error> {
        let (_, public) = sealed::try_load(seed)?;
        Ok(public)
    }

    pub fn public_key(&self) -> [u8; 32] {
        self.public_key
    }

    /// Configures server authentication without requesting a client identity.
    pub fn server(self) -> Result<ServerConfig, crate::Error> {
        self.server_with(None)
    }

    /// Requires the client's configured key and proof of private-key possession.
    pub fn server_auth(self, pin: [u8; 32]) -> Result<ServerConfig, crate::Error> {
        self.server_with(Some(pin))
    }

    fn server_with(self, pin: Option<[u8; 32]>) -> Result<ServerConfig, crate::Error> {
        let builder = ServerConfig::try_tls13()?;
        let builder = match pin {
            Some(key) => {
                let verifier = Peer::pinned(key, &builder);
                builder.with_client_cert_verifier(verifier)
            }
            None => builder.with_no_client_auth(),
        };
        let resolver = Arc::new(AlwaysResolvesServerRawPublicKeys::new(self.key));
        let mut config = builder.with_cert_resolver(resolver);
        config.send_tls13_tickets = 0;
        config.session_storage = Arc::new(NoServerSessionStorage {});
        if let Some(cache) = Arc::get_mut(&mut config.cert_compression_cache) {
            *cache = CompressionCache::Disabled;
        }
        Ok(config)
    }

    /// Requires the server's configured key and proof of private-key possession.
    pub fn client(pin: [u8; 32]) -> Result<ClientConfig, crate::Error> {
        Self::client_with(pin, None)
    }

    /// Authenticates both peers with their configured raw public keys.
    pub fn mutual(self, pin: [u8; 32]) -> Result<ClientConfig, crate::Error> {
        Self::client_with(pin, Some((self.key, self._thread)))
    }

    fn client_with(
        pin: [u8; 32],
        identity: Option<(Arc<CertifiedKey>, ThreadBound)>,
    ) -> Result<ClientConfig, crate::Error> {
        let builder = ClientConfig::try_tls13()?;
        let verifier = Peer::pinned(pin, &builder);
        let builder = builder
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        let mut config = match identity {
            Some((key, _thread)) => builder
                .with_client_cert_resolver(Arc::new(AlwaysResolvesClientRawPublicKeys::new(key))),
            None => builder.with_no_client_auth(),
        };
        config.resumption = Resumption::disabled();
        if let Some(cache) = Arc::get_mut(&mut config.cert_compression_cache) {
            *cache = CompressionCache::Disabled;
        }
        Ok(config)
    }
}

#[derive(Debug)]
struct Peer {
    spki: [u8; 44],
    algorithms: WebPkiSupportedAlgorithms,
}

impl Peer {
    const TLS12: Result<HandshakeSignatureValid, Error> =
        Err(Error::PeerIncompatible(PeerIncompatible::Tls12NotOffered));
    const SCHEME: SignatureScheme = SignatureScheme::ED25519;

    fn pinned<S: ConfigSide>(
        public: [u8; 32],
        builder: &ConfigBuilder<S, WantsVerifier>,
    ) -> Arc<Self> {
        let mut spki = [0; 44];
        spki[..12].copy_from_slice(&SPKI);
        spki[12..].copy_from_slice(&public);
        Arc::new(Self {
            spki,
            algorithms: builder.crypto_provider().signature_verification_algorithms,
        })
    }

    fn verify(&self, leaf: &CertificateDer<'_>, chain: &[CertificateDer<'_>]) -> Result<(), Error> {
        if !chain.is_empty() || leaf.as_ref() != self.spki {
            return Err(Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(())
    }

    fn signature(
        &self,
        message: &[u8],
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature_with_raw_key(
            message,
            &SubjectPublicKeyInfoDer::from(self.spki.as_slice()),
            dss,
            &self.algorithms,
        )
    }
}

impl ServerCertVerifier for Peer {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        _name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.verify(leaf, chain)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Self::TLS12
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        _cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.signature(message, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![Self::SCHEME]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

impl ClientCertVerifier for Peer {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        leaf: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        self.verify(leaf, chain)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Self::TLS12
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        _cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.signature(message, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![Self::SCHEME]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}
