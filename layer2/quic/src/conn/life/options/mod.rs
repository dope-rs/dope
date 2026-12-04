use crate::{conn, proto::datagram::Size, proto::param};
use conn::stream;

pub mod capacity;
mod dgram;
mod path;
mod security;
mod streams;

use capacity::Capacities;
use dgram::Datagrams;
pub use dgram::Dgram;
pub use path::Path;
pub(in crate::conn) use path::{Flow, Identity, Transport};
pub use security::Security;
pub use streams::Streams;
pub(in crate::conn) use streams::{Limits, Parts};

#[derive(Default)]
pub struct Config {
    pub path: Path,
    pub dgrams: Dgram,
    pub streams: Streams,
    pub journals: Capacities,
    pub security: Security,
}

/// Protocol-ready connection options produced by checked configuration.
pub struct Options {
    pub(in crate::conn) transport: Transport,
    pub(in crate::conn) datagrams: Datagrams,
    pub(in crate::conn) streams: Limits,
    pub journals: Capacities,
    pub security: Security,
}

impl Default for Options {
    fn default() -> Self {
        const PATH: (Transport, [stream::Count; 2]) = const {
            match Path::DEFAULT.try_prove() {
                Ok(value) => value,
                Err(_) => panic!("path"),
            }
        };
        Self {
            transport: PATH.0,
            datagrams: const {
                match Dgram::DEFAULT.try_prove() {
                    Ok(value) => value,
                    Err(_) => panic!("datagrams"),
                }
            },
            streams: const {
                match Streams::DEFAULT.try_prove(PATH.1) {
                    Ok(value) => value,
                    Err(_) => panic!("streams"),
                }
            },
            journals: Capacities::default(),
            security: Security::default(),
        }
    }
}

impl From<Options> for Config {
    fn from(options: Options) -> Self {
        let Options {
            transport: path,
            datagrams: dgrams,
            streams,
            journals,
            security,
        } = options;
        Self {
            path: path.into_draft(),
            dgrams: dgrams.into_draft(),
            streams: streams.into_draft(),
            journals,
            security,
        }
    }
}

impl TryFrom<Config> for Options {
    type Error = Invalid;

    fn try_from(config: Config) -> Result<Self, Invalid> {
        let Config {
            path,
            dgrams,
            streams,
            journals,
            security,
        } = config;
        let (path, peer) = path.try_prove()?;
        let dgrams = dgrams.try_prove()?;
        let streams = streams.try_prove(peer)?;
        Ok(Self {
            transport: path,
            datagrams: dgrams,
            streams,
            journals,
            security,
        })
    }
}

impl Options {
    pub const fn params(&self) -> &param::Set {
        self.transport.params()
    }

    pub const fn max_pmtu(&self) -> u64 {
        self.transport.max_pmtu().get()
    }

    pub(crate) fn cap_udp(&mut self, cap: Size) {
        self.transport.cap_udp(cap);
    }

    pub(crate) fn packet_max(&self) -> usize {
        self.transport.max_pmtu().get() as usize
    }

    pub(crate) fn copy(&self) -> Self {
        Self {
            transport: self.transport.clone(),
            datagrams: self.datagrams,
            streams: self.streams,
            journals: self.journals,
            security: Security {
                stateless_reset_secret: self.security.stateless_reset_secret.clone(),
                require_address_validation: self.security.require_address_validation,
                retry_token_secret: self.security.retry_token_secret.clone(),
            },
        }
    }
}

impl TryFrom<param::Set> for Options {
    type Error = Invalid;

    fn try_from(params: param::Set) -> Result<Self, Self::Error> {
        let mut config = Config::default();
        config.path.params = params;
        Self::try_from(config)
    }
}

/// Exact reason connection options could not be promoted.
#[derive(Debug)]
pub enum Invalid {
    PacketJournal {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    CryptoJournal {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    ControlJournal {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    StreamJournal {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    Pmtu {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    PendingDatagrams {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    IncomingDatagrams {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    StreamEvents {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    ReceiveSegments {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    SendBytes {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    SendResident {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    SendSegments {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    LocalBidi {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    LocalUni {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    InitialData {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    LocalBidiData {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    RemoteBidiData {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    StreamUniData {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    PeerBidi {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    PeerUni {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    ConnectionIds {
        actual: u64,
        minimum: u64,
        maximum: u64,
    },
    Reconnect,
}
