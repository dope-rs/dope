pub mod forced;
pub mod gso;
pub mod loopback;
pub mod pooled;
pub mod ice;
pub mod reap;
pub mod relay;

pub mod suffix;
use crate::common::{recovery, suite::peers::packet};
use dope::core::{
    Errno,
    driver::{result::SubmitError, schedule::clock, settings::errors::Claim},
    executor::drive,
    io::datagram::ReceiveError,
};
use dope::manifold::network::datagram::RejectCause;
use dope::runtime::shutdown;
use dope_quic::conn::life::options::Invalid;
use dope_quic::conn::wire::path::probe;
use dope_quic::proto::param;
use dope_quic::runtime::{
    endpoint::{self, config},
    mux::builder,
};
use dope_quic::{
    client,
    conn::{
        output::transmit,
        stream::{self, recv::hold},
    },
    errors::{self, detail},
};
use dope_test::harness::peer;
use std::{net::SocketAddr, time::Instant};

#[derive(Debug)]
pub enum Error {
    Plan(endpoint::PlanError),
    Config(config::Error),
    Claim(Claim),
    Bind(endpoint::BindError),
    Drive(drive::Error),
    Timer(clock::Range),
    Shutdown(shutdown::CreateError),
    Signal(shutdown::FireError),
    Retire(recovery::Error),
    Socket(peer::Error),
    Relay(relay::SendError),
    HandshakeData,
    Connection,
    Identity(dope_tls::Error),
    Tls(dope_tls::Error),
    Receive(errors::Receive),
    Packet {
        from: SocketAddr,
        error: errors::Receive,
        len: usize,
    },
    Peer(packet::Error),
    Output(transmit::Error),
    NativeReceive(ReceiveError),
    NativeReject(RejectCause),
    NativeSend(Errno),
    NativeGso(Errno),
    NativeSubmit(SubmitError),
    Connect(errors::Connect),
    Attempt {
        attempt: client::AttemptId,
        error: errors::Connect,
    },
    Connected(client::SlotId),
    Diagnostic(detail::Diagnostic),
    Certificate(rustls::Error),
    PushDatagram,
    PushStream,
    Access(errors::Access),
    Stream(stream::Error),
    Send(errors::SendFailure<Vec<u8>>),
    Limits(builder::Error),
    Storage(builder::Failure),
    Options(Invalid),
    Parameters(param::Error),
    Probe(probe::Error),
    Deadline(Instant),
    EmptyReply,
    TerminalClose,
    Release(hold::ErrorKind),
    RotationUnavailable,
    Certificates(usize),
    CertificateOverflow,
    Established {
        client: usize,
        server: usize,
    },
    Route {
        actual: SocketAddr,
        expected: SocketAddr,
    },
}

impl Error {
    pub(crate) fn rank(&self) -> u8 {
        match self {
            Self::Receive(_) => 0,
            Self::Output(_) => 1,
            Self::NativeReceive(_) => 2,
            Self::NativeReject(_) => 3,
            Self::NativeSend(_) | Self::NativeGso(_) | Self::NativeSubmit(_) => 4,
            Self::Certificates(_) => 5,
            _ => 6,
        }
    }
}
