use dope::core::{driver::schedule::clock, io::datagram::ReceiveError};
use dope::manifold::network::datagram::{RejectCause, send};
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    errors,
    runtime::mux::handler::{self, writable},
    stream::release,
};
use dope_tls::config::Ext as _;
use o3::buffer::hold::evidence;
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};
use std::{pin::Pin};

#[derive(Default)]
pub struct Events<'d> {
    pub received_error: Option<errors::Receive>,
    pub transmitted: Option<errors::Transmit<id::Driver<'d>, 0>>,
    pub receive_error: Option<ReceiveError>,
    pub rejected: Option<RejectCause>,
    pub failed: Option<(send::Outcome, usize)>,
    pub established: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub certificates: usize,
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
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                self.get_mut().established.push(handle);
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(
            interest,
            handler::Interest::Transport | handler::Interest::Socket
        )
        .then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut &mut Events<'d>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.get_mut().received_error.get_or_insert(error);
            }
            SocketEvent::Transmit(error) => {
                self.get_mut().transmitted.get_or_insert(error);
            }
            SocketEvent::Receive(_, error) => {
                self.get_mut().receive_error.get_or_insert(error);
            }
            SocketEvent::Rejected(_, error) => {
                self.get_mut().rejected.get_or_insert(error);
            }
            SocketEvent::Settled(_, _, _, outcome, payload, _) => {
                self.get_mut().settle(outcome, payload);
            }
            _ => {}
        }
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut &mut Events<'d>> {
    type Mode = evidence::Off;
}

impl<'d, I, P> events::Certificate<I, P> for Pin<&mut &mut Events<'d>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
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
