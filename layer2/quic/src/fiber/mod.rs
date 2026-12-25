//! QUIC as a resource of a service: a connection is a value that a fiber holds, a stream is a pipe

use crate::{app, codec, endpoint};
use dope::{socket::install, timer};
use dope_fiber::time;
use dope_tls::{rustls, rustls::pki_types};
use std::{fmt, net};

mod board;
mod conn;
mod detour;
mod dial;
mod door;
mod keeper;
mod mux;
mod socket;
mod talk;

pub use conn::Conn;
pub use detour::Detour;
pub use dial::Dial;
pub use door::Door;
pub use keeper::Keeper;
pub use socket::Socket;

/// datagrams that wait at once: for a socket on their way out, for each fiber on their way in
const MAILS: usize = 64;

/// what a kind of peer may do
///
/// ```
/// use dope::timer::Span;
/// use dope_quic::{app::Limits, fiber::Terms};
///
/// /// one stream of 64 KB at a time, and datagrams
/// struct Guest;
///
/// impl Terms for Guest {
///     const LIMITS: Limits = Limits {
///         streams: [1, 0],
///         data: [65536; 2],
///         datagram: 1200,
///         idle: Span::ms(30_000),
///     };
/// }
/// ```
pub trait Terms: 'static {
    const LIMITS: app::Limits;
}

/// nobody
impl Terms for () {
    const LIMITS: app::Limits = app::Limits {
        streams: [0; 2],
        data: [0; 2],
        datagram: 0,
        idle: timer::Span::NEVER,
    };
}

/// how guests are served
#[derive(Clone)]
pub struct Serve {
    pub tls: rustls::ServerConfig,
    /// if it is the same behind a restart, guests of the life before hear that they are over
    pub secret: zeroize::Zeroizing<Vec<u8>>,
}

/// where a socket listens, and whether anybody may come
#[derive(Clone)]
pub struct Config {
    pub bind: net::SocketAddr,
    pub serve: Option<Serve>,
}

/// whom to dial, and by which name and roots he is the right one
#[derive(Clone)]
pub struct Target {
    pub path: net::SocketAddr,
    pub name: pki_types::ServerName<'static>,
    pub caller: endpoint::Caller,
}

/// why a connection is over, or has not come about
#[derive(Clone, Debug, PartialEq)]
pub enum Over {
    /// by our own [`Conn::close`]
    Local,
    /// the peer closed it with this code
    Peer(u64),
    /// the peer's transport gave it up, with this code (RFC 9000, 20.1); with 2 it has no place for us
    Refused(u64),
    /// nothing was heard for too long
    Late,
    /// there was no place for it
    Full,
    /// the peer has forgotten it
    Gone,
    Wire(codec::Code),
    Tls(rustls::Error),
}

impl<E> From<app::Closed<E>> for Over {
    fn from(how: app::Closed<E>) -> Self {
        match how {
            app::Closed::Local(_) | app::Closed::App(_) => Self::Local,
            app::Closed::Peer {
                app: true, code, ..
            } => Self::Peer(code.get()),
            app::Closed::Peer { code, .. } => Self::Refused(code.get()),
            app::Closed::Late => Self::Late,
            app::Closed::Spare => Self::Full,
            app::Closed::Reset => Self::Gone,
            app::Closed::Broken(crate::Error::Wire(code, _)) => Self::Wire(code),
            app::Closed::Broken(crate::Error::Tls(why, _)) => Self::Tls(why),
        }
    }
}

impl From<time::Elapsed> for Over {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

impl fmt::Display for Over {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local => f.write_str("closed by us"),
            Self::Peer(code) => write!(f, "closed by the peer with {code}"),
            Self::Refused(code) => write!(f, "refused by the peer with {code:#x}"),
            Self::Late => f.write_str("nothing was heard in time"),
            Self::Full => f.write_str("no place for one more connection"),
            Self::Gone => f.write_str("the peer knows nothing of it"),
            Self::Wire(code) => write!(f, "broken: {code:?}"),
            Self::Tls(why) => why.fmt(f),
        }
    }
}

impl std::error::Error for Over {}

/// why a socket does not open
#[derive(Debug)]
pub enum Error {
    Bind(install::Error),
    Secret(aws_lc_rs::error::Unspecified),
    Start(endpoint::Start),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bind(cause) => cause.fmt(f),
            Self::Secret(_) => f.write_str("the crypto library rejects the secret"),
            Self::Start(cause) => cause.fmt(f),
        }
    }
}

impl std::error::Error for Error {}
