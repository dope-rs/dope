use dope_quic::conn::life::tls::clients;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;

use dope_quic::conn::id;
use dope_quic::errors;
use dope_quic::runtime::mux::handler;

use dope_tls::config;
use rustls::pki_types::{ServerName, SubjectPublicKeyInfoDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::{CertifiedKey, Signer, SigningKey};
use rustls::{ServerConfig, SignatureAlgorithm, SignatureScheme};

pub fn client(pin: [u8; 32]) -> Result<clients::Authority, dope_tls::Error> {
    let config = config::raw::Identity::client(pin)?;
    Ok(clients::Authority::try_new(
        config,
        ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
    )?)
}

/// Retains the resolved identity and changes only its CertificateVerify signature.
#[derive(Debug)]
pub struct Forged<T>(T);

impl Forged<Arc<dyn ResolvesServerCert>> {
    pub fn install(config: &mut ServerConfig) {
        config.cert_resolver = Arc::new(Self(Arc::clone(&config.cert_resolver)));
    }
}

impl ResolvesServerCert for Forged<Arc<dyn ResolvesServerCert>> {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let mut key = (*self.0.resolve(hello)?).clone();
        key.key = Arc::new(Forged(key.key));
        Some(Arc::new(key))
    }

    fn only_raw_public_keys(&self) -> bool {
        self.0.only_raw_public_keys()
    }
}

impl SigningKey for Forged<Arc<dyn SigningKey>> {
    fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
        Some(Box::new(Forged(self.0.choose_scheme(offered)?)))
    }

    fn public_key(&self) -> Option<SubjectPublicKeyInfoDer<'_>> {
        self.0.public_key()
    }

    fn algorithm(&self) -> SignatureAlgorithm {
        self.0.algorithm()
    }
}

impl Signer for Forged<Box<dyn Signer>> {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        let mut signed = self.0.sign(message)?;
        if let Some(byte) = signed.first_mut() {
            *byte ^= 1;
        }
        Ok(signed)
    }

    fn scheme(&self) -> SignatureScheme {
        self.0.scheme()
    }
}

#[derive(Clone, Copy)]
pub enum Kind {
    Raw,
    X509,
}

impl Kind {
    pub const fn oid(&self) -> &[u8] {
        match self {
            Self::Raw => &[0x06, 0x03, 0x2b, 0x65, 0x70],
            Self::X509 => &[0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01],
        }
    }

    pub fn error(self) -> rustls::CertificateError {
        match self {
            Self::Raw => rustls::CertificateError::ApplicationVerificationFailure,
            Self::X509 => rustls::CertificateError::BadSignature,
        }
    }

    pub fn alert(self) -> rustls::AlertDescription {
        match self {
            Self::Raw => rustls::AlertDescription::AccessDenied,
            Self::X509 => rustls::AlertDescription::DecryptError,
        }
    }
}

#[derive(Default)]
pub struct Authentication<'d, const ID: u8> {
    pub ready: Option<id::Handle<id::Driver<'d>, ID>>,
    pub errors: Vec<errors::Receive>,
    pub certificates: Vec<rustls::Error>,
    pub failed: Option<(dope_quic::client::AttemptId, errors::Connect)>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>>
    for Authentication<'d, ID>
{
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const CLOSING: bool = true;
    const PULL_DATAGRAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        connection: dope_quic::conn::scope::Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        assert!(connection.view().is_opening());
        assert!(connection.view().peer_certificates().is_none());
        Ok(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: dope_quic::conn::scope::Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        self.get_mut().ready = Some(handle);
    }

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        connection: dope_quic::conn::scope::Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) {
        if self.get_mut().errors.iter().any(|error| {
            matches!(
                error,
                errors::Receive::Packet(dope_quic::conn::Error::Handshake(
                    dope_quic::conn::wire::Handshake {
                        error: rustls::Error::InvalidCertificate(
                            rustls::CertificateError::BadSignature
                        ),
                        ..
                    }
                ))
            )
        }) {
            assert!(matches!(
                connection.view().state(),
                dope_quic::conn::State::Closing
                    | dope_quic::conn::State::Draining
                    | dope_quic::conn::State::Closed
            ));
        }
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().errors.push(error);
    }
}

impl<'d, const ID: u8> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut Authentication<'d, ID>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'peer, 'd, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Authentication<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        error: &rustls::Error,
    ) {
        self.as_mut().get_mut().certificates.push(error.clone());
    }
}

impl<'d, const ID: u8> dope_quic::client::protocol::Protocol<'d> for &mut Authentication<'d, ID> {
    type Receive = Vec<u8>;
    type Writable = handler::writable::Off;

    const DATAGRAMS: dope_quic::client::protocol::Datagrams =
        dope_quic::client::protocol::Datagrams::Pull;
    const STREAMS: dope_quic::client::protocol::Streams =
        dope_quic::client::protocol::Streams::Pull;

    fn connect<'scope>(self: Pin<&'scope mut Self>, _: dope_quic::client::SlotScope<'scope>) {}

    fn failed(
        self: Pin<&mut Self>,
        attempt: dope_quic::client::AttemptScope<'_, 'd>,
        error: errors::Connect,
    ) {
        self.get_mut().failed.get_or_insert((attempt.id(), error));
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: dope_quic::client::SlotScope<'scope>,
        _: Self::Receive,
    ) {
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: dope_quic::client::SlotScope<'scope>,
        _: dope_quic::wire::stream::Id,
        _: Option<Self::Receive>,
        _: bool,
    ) {
    }

    fn stream_event<'scope>(
        self: Pin<&'scope mut Self>,
        _: dope_quic::client::SlotScope<'scope>,
        _: dope_quic::conn::stream::Event,
    ) {
    }

    fn close<'scope>(self: Pin<&'scope mut Self>, _: dope_quic::client::SlotScope<'scope>) {}

    fn closing<'scope, const DOMAIN: u8>(
        self: Pin<&'scope mut Self>,
        _: dope_quic::client::SlotScope<'scope>,
        connection: dope_quic::conn::life::status::View<'scope, 'd, DOMAIN, Self::Receive>,
    ) {
        if self.get_mut().errors.iter().any(|error| {
            matches!(
                error,
                errors::Receive::Packet(dope_quic::conn::Error::Handshake(
                    dope_quic::conn::wire::Handshake {
                        error: rustls::Error::InvalidCertificate(
                            rustls::CertificateError::BadSignature
                        ),
                        ..
                    }
                ))
            )
        }) {
            assert!(matches!(
                connection.state(),
                dope_quic::conn::State::Closing
                    | dope_quic::conn::State::Draining
                    | dope_quic::conn::State::Closed
            ));
        }
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().errors.push(error);
    }

    fn diagnostic(self: Pin<&mut Self>, _: SocketAddr, _: &errors::detail::Diagnostic, _: usize) {}

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        error: &rustls::Error,
    ) {
        self.get_mut().certificates.push(error.clone());
    }
}
