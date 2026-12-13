pub mod forced;
pub mod gso;
pub mod ice;
pub mod loopback;
pub mod pooled;
pub mod reap;
pub mod relay;

pub mod suffix;
use crate::common::{recovery, suite::peers::packet};
use dope::core::{
    Errno,
    driver::{
        life::{creation::Cause, domain},
        result::{Refused, SubmitError},
        schedule::clock,
        settings::errors::Claim,
    },
    executor::{Kind, drive},
    io::datagram::ReceiveError,
};
use dope::manifold::network::datagram::RejectCause;
use dope::runtime::shutdown;
use dope_quic::conn::life::options::Invalid;
use dope_quic::proto::param;
use dope_quic::runtime::endpoint::{self, config};
use dope_quic::{
    client,
    conn::{
        output::transmit,
        stream::{self, recv::hold},
    },
    errors::{self, detail},
};
use dope_test::harness::peer;
use std::{convert::Infallible, net::SocketAddr, time::Instant};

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
    Refused(Refused),
    Cleanup {
        primary: String,
        cleanup: String,
    },
    DriverRelease {
        primary: String,
        cleanup: String,
    },
    Domain(domain::Cause<Infallible>),
    Retire(recovery::Error),
    Socket(peer::Error),
    Relay(relay::SendError),
    HandshakeData,
    Connection,
    Identity(dope_tls::Error),
    Tls(dope_tls::Error),
    Receive(errors::Receive),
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
    Options(Invalid),
    Parameters(param::Error),
    Deadline(Instant),
    EmptyReply,
    TerminalClose,
    Release(hold::ErrorKind),
    Certificates(usize),
    Route {
        actual: SocketAddr,
        expected: SocketAddr,
    },
}

impl Error {
    pub(crate) fn certificate(out: &mut Option<Self>, error: &rustls::Error) {
        out.get_or_insert_with(|| Self::Certificate(error.clone()));
    }

    pub(crate) fn diagnostic(out: &mut Option<Self>, detail: &detail::Diagnostic) {
        out.get_or_insert_with(|| Self::Diagnostic(detail.clone()));
    }
}

impl From<Cause<'_, &Infallible>> for Error {
    fn from(cause: Cause<'_, &Infallible>) -> Self {
        match cause {
            Cause::Create(Kind::Refused(error)) => Self::Refused(error.clone()),
            Cause::Create(Kind::Cleanup(primary, cleanup)) => Self::Cleanup {
                primary: format!("{primary:?}"),
                cleanup: format!("{cleanup:?}"),
            },
            Cause::Create(Kind::Release(primary, cleanup)) => Self::DriverRelease {
                primary: format!("{primary:?}"),
                cleanup: format!("{cleanup:?}"),
            },
            Cause::Domain(error) => Self::Domain(error.map_storage(|never| *never)),
        }
    }
}

impl From<drive::Error> for Error {
    fn from(error: drive::Error) -> Self {
        Self::Drive(error)
    }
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
