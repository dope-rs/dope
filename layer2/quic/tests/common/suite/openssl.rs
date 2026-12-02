use dope::core::{driver::schedule::clock, io::datagram::ReceiveError};
use dope::manifold::network::datagram::{RejectCause, send};
use dope_quic::{
    conn::{id, scope::Access},
    errors,
    runtime::mux::handler,
};
use dope_tls::config::Ext as _;
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};
use std::{net::SocketAddr, pin::Pin};

#[derive(Default)]
pub struct Events<'d> {
    pub received_error: Option<errors::Receive>,
    pub transmitted: Option<errors::Transmit<id::Driver<'d>, 0>>,
    pub receive_error: Option<dope::core::io::datagram::ReceiveError>,
    pub rejected: Option<dope::manifold::network::datagram::RejectCause>,
    pub failed: Option<(send::Outcome, usize)>,
    pub established: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub certificates: usize,
    pub received: usize,
    pub sent: usize,
}

impl Events<'_> {
    fn settle(&mut self, outcome: &send::Outcome, payload: &[u8]) {
        let failure = match outcome {
            send::Outcome::Sent(sent) if sent.into_raw() as usize == payload.len() => {
                self.sent += 1;
                return;
            }
            send::Outcome::Sent(sent) => send::Outcome::Sent(*sent),
            send::Outcome::Failed(error) => send::Outcome::Failed(*error),
            send::Outcome::GsoFailed(error) => send::Outcome::GsoFailed(*error),
            send::Outcome::Submit(error) => send::Outcome::Submit(*error),
            send::Outcome::Shutdown => return,
        };
        self.failed.get_or_insert((failure, payload.len()));
    }
}

impl<'d> handler::Handler<'d, 0, Vec<u8>, id::Driver<'d>> for &mut Events<'d> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const SOCKET: bool = true;
    const INGRESS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Option<()> {
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut().established.push(handle);
    }

    fn ingress<'driver>(self: Pin<&mut Self>, _: SocketAddr, _: usize, _: clock::Moment<'driver>) {
        self.get_mut().received += 1;
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().received_error.get_or_insert(error);
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, 0>) {
        self.get_mut().transmitted.get_or_insert(error);
    }

    fn receive_error(self: Pin<&mut Self>, _: id::Domain<id::Driver<'d>, 0>, error: ReceiveError) {
        self.get_mut().receive_error.get_or_insert(error);
    }

    fn rejected(self: Pin<&mut Self>, _: id::Domain<id::Driver<'d>, 0>, error: RejectCause) {
        self.get_mut().rejected.get_or_insert(error);
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, 0>,
        _: <id::Driver<'d> as id::Temporal>::Queued<0>,
        _: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.get_mut().settle(outcome, payload);
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, 0>,
        _: <id::Driver<'d> as id::Temporal>::Flight<0>,
        _: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.get_mut().settle(outcome, payload);
    }
}

impl<'d> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, 0>>
    for Pin<&mut &mut Events<'d>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'d, 'peer>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut &mut Events<'d>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        _: &'peer SocketAddr,
        _: &rustls::Error,
    ) {
        self.certificates += 1;
    }
}

pub struct Identity {
    pub key: Vec<u8>,
    pub chain: [Vec<u8>; 1],
}

impl Identity {
    pub fn server(self) -> Result<ServerConfig, dope_tls::Error> {
        let mut tls = ServerConfig::try_tls13()?
            .with_no_client_auth()
            .with_single_cert(
                self.chain.into_iter().map(CertificateDer::from).collect(),
                PrivatePkcs8KeyDer::from(self.key).into(),
            )
            .map_err(dope_tls::Error::Tls)?;
        tls.alpn_protocols = vec![b"h3".to_vec()];
        Ok(tls)
    }
}

pub const COMMANDS: [&[&str]; 4] = [
    &[
        "genpkey",
        "-algorithm",
        "EC",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-out",
        "key.pem",
    ],
    &[
        "pkcs8", "-topk8", "-nocrypt", "-in", "key.pem", "-outform", "DER", "-out", "key.der",
    ],
    &[
        "req",
        "-new",
        "-x509",
        "-key",
        "key.pem",
        "-sha256",
        "-days",
        "1",
        "-subj",
        "/CN=127.0.0.1",
        "-addext",
        "subjectAltName=IP:127.0.0.1",
        "-addext",
        "basicConstraints=critical,CA:FALSE",
        "-addext",
        "keyUsage=critical,digitalSignature",
        "-addext",
        "extendedKeyUsage=serverAuth,clientAuth",
        "-out",
        "cert.pem",
    ],
    &[
        "x509", "-in", "cert.pem", "-outform", "DER", "-out", "cert.der",
    ],
];
