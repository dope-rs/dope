use dope::core::driver::schedule::clock;
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    conn::{
        self, id,
        life::tls::clients,
        scope::Access,
        wire::{self, ingress::events},
    },
    errors,
    runtime::mux::handler::{self, writable},
    stream::{self, release},
};
use dope_tls::config::keys;
use o3::buffer::hold::evidence;
use rustls::pki_types::SubjectPublicKeyInfoDer;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::{CertifiedKey, Signer, SigningKey};
use rustls::{ServerConfig, SignatureAlgorithm, SignatureScheme};
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::sync::Arc;

pub(crate) fn client(pin: [u8; 32]) -> Result<clients::Authority, dope_tls::Error> {
    let config = keys::Identity::client(pin)?;
    Ok(clients::Authority::try_new((config, Ipv4Addr::LOCALHOST))?)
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
pub struct Auth<'d, const ID: u8> {
    pub ready: Option<id::Handle<id::Driver<'d>, ID>>,
    pub errors: Vec<errors::Receive>,
    pub certificates: Vec<rustls::Error>,
}

impl<'d, const ID: u8, B: stream::Recv> handler::Handler<'d, ID, B, id::Driver<'d>>
    for Auth<'d, ID>
{
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const CLOSING: bool = true;
    const DATAGRAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        conn: Access<'scope, 'd, ID, B>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        assert!(conn.view().output().lifecycle.state.is_opening());
        assert!(conn.view().tls().certs().is_none());
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        conn: Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                self.get_mut().ready = Some(handle);
            }
            Change::Closing => {
                if self.get_mut().errors.iter().any(|error| {
                    matches!(
                        error,
                        errors::Receive::Packet(conn::Error::Handshake(wire::Handshake {
                            error: rustls::Error::InvalidCertificate(
                                rustls::CertificateError::BadSignature
                            ),
                            ..
                        }))
                    )
                }) {
                    assert!(matches!(
                        conn.view().output().lifecycle.state,
                        conn::State::Closing | conn::State::Draining | conn::State::Closed
                    ));
                }
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd, const ID: u8> Observe<SocketEvent<'event, id::Driver<'d>, ID>>
    for Pin<&mut Auth<'d, ID>>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, ID>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.get_mut().errors.push(error);
            }
            _ => {}
        }
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut Auth<'d, ID>> {
    type Mode = evidence::Off;
}

impl<'d, I, P, const ID: u8> events::Certificate<I, P> for Pin<&mut Auth<'d, ID>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.as_mut().get_mut().certificates.push(error.clone());
    }
}
