use dope_tls::config::keys::Identity;
use std::sync::Arc;

use dope_test::harness::peer;
use dope_tls::config::Ext as _;
use rcgen::{CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair, PKCS_ED25519};
use rustls::{
    CertificateError, ClientConfig, RootCertStore, ServerConfig, ServerConnection,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

use crate::common::native;
use native::Error;

#[derive(Clone, Copy)]
pub enum Kind {
    Raw,
    X509,
}

impl Kind {
    pub fn certificate<'a>(
        seed: [u8; 32],
        name: &str,
    ) -> Result<(CertificateDer<'a>, PrivateKeyDer<'a>), rcgen::Error> {
        let mut params = CertificateParams::default();
        params.subject_alt_names = vec![rcgen::SanType::DnsName(name.try_into()?)];
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        params.not_before = rcgen::date_time_ymd(2020, 1, 1);
        params.not_after = rcgen::date_time_ymd(2030, 1, 1);
        params.is_ca = IsCa::NoCa;
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];

        let mut pkcs8 = Vec::with_capacity(48);
        pkcs8.extend_from_slice(&[
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
            0x04, 0x20,
        ]);
        pkcs8.extend_from_slice(&seed);
        let private = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(pkcs8));
        let key = KeyPair::from_der_and_sign_algo(&private, &PKCS_ED25519)?;
        let cert = CertificateDer::from(params.self_signed(&key)?);
        Ok((cert, private))
    }

    pub fn trusted() -> Result<(Arc<RootCertStore>, ServerConfig), Error> {
        let (cert, key) = Self::certificate([9; 32], "host.local").map_err(Error::Certificate)?;
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_slice(cert.as_ref()))
            .map_err(Error::Tls)?;
        let server = ServerConfig::try_tls13()
            .map_err(Error::Config)?
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .map_err(Error::Tls)?;
        Ok((Arc::new(roots), server))
    }

    pub fn configs(self) -> Result<(ClientConfig, ServerConfig), Error> {
        match self {
            Self::Raw => {
                let expected = Identity::try_public(&[0x71; 32]).map_err(Error::Config)?;
                let client = Identity::client(expected).map_err(Error::Config)?;
                let server = Identity::from_seed(&[0x72; 32])
                    .map_err(Error::Config)?
                    .server()
                    .map_err(Error::Config)?;
                Ok((client, server))
            }
            Self::X509 => {
                let (trusted, _) =
                    Self::certificate([0x71; 32], "trusted.example").map_err(Error::Certificate)?;
                let (cert, key) =
                    Self::certificate([0x72; 32], "example.com").map_err(Error::Certificate)?;
                let mut roots = RootCertStore::empty();
                roots.add(trusted).map_err(Error::Tls)?;
                let client = ClientConfig::try_tls13()
                    .map_err(Error::Config)?
                    .with_root_certificates(roots)
                    .with_no_client_auth();
                let server = ServerConfig::try_tls13()
                    .map_err(Error::Config)?
                    .with_no_client_auth()
                    .with_single_cert(vec![cert], key)
                    .map_err(Error::Tls)?;
                Ok((client, server))
            }
        }
    }

    pub fn error(self) -> rustls::Error {
        rustls::Error::InvalidCertificate(match self {
            Self::Raw => CertificateError::ApplicationVerificationFailure,
            Self::X509 => CertificateError::UnknownIssuer,
        })
    }
    pub fn serve(config: ServerConfig, stream: &peer::Stream<'_>) -> Result<rustls::Error, Error> {
        let mut server = ServerConnection::new(Arc::new(config))
            .map(rustls::Connection::Server)
            .map_err(Error::Tls)?;
        loop {
            native::write(&mut server, stream)?;
            match native::read(&mut server, stream) {
                Ok(()) => {}
                Err(Error::Tls(cause)) => return Ok(cause),
                Err(error) => return Err(error),
            }
        }
    }
}
