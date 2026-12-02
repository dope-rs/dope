pub mod forced;
pub mod gso;
pub mod loopback;
pub mod pooled;
pub mod reap;
pub mod relay;

pub mod suffix;

use dope_quic::conn::life::options::builder::Invalid;
use dope_quic::conn::wire::path::probe;
use dope_quic::errors;
use dope_quic::proto::param;
use dope_quic::runtime::mux::builder;
use std::{net::SocketAddr, time::Instant};

#[derive(Debug)]
pub enum Error {
    Identity(dope_tls::Error),
    Tls(dope_tls::Error),
    Receive(errors::Receive),
    Peer(crate::common::suite::peers::packet::Error),
    Output(dope_quic::conn::output::transmit::Error),
    NativeReceive(dope::core::io::datagram::ReceiveError),
    NativeReject(dope::manifold::network::datagram::RejectCause),
    NativeSend(dope::core::Errno),
    NativeGso(dope::core::Errno),
    NativeSubmit(dope::core::driver::result::SubmitError),
    Connect(errors::Connect),
    Attempt {
        attempt: dope_quic::client::AttemptId,
        error: errors::Connect,
    },
    Connected(dope_quic::client::SlotId),
    Diagnostic(errors::detail::Diagnostic),
    Certificate(rustls::Error),
    PushDatagram,
    PushStream,
    Access(errors::Access),
    Send(errors::SendFailure<Vec<u8>>),
    Limits(builder::Error),
    Storage(builder::Failure),
    Options(Invalid),
    Parameters(param::Error),
    Probe(probe::Error),
    Deadline(Instant),
    EmptyReply,
    TerminalClose,
    Release(dope_quic::conn::stream::recv::hold::ErrorKind),
    RotationUnavailable,
    Certificates(usize),
    CertificateOverflow,
    Established {
        client: usize,
        server: usize,
    },
    Route(SocketAddr),
}
