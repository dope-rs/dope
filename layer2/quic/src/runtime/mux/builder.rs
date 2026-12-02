use dope::core;
use dope::core::driver::schedule::ready::task::owner;
use o3::alloc;
use o3::base::time::Positive;
use o3::depot::capacity;

use crate::wire::packet::long::retry;
use crate::{errors, runtime::mux};
use mux::router;

/// Invalid mux capacity relationship.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Connections { got: usize, max: usize },
    Packets { got: usize, max: usize },
    Bytes { got: usize, max: usize },
}

/// Exact failure while allocating and binding a complete mux.
#[derive(Debug)]
pub enum Failure {
    Connection(errors::Connect),
    Retry(retry::Crypto),
    Storage(router::Error),
    Workspace(alloc::Error),
    Output {
        packets: capacity::Count,
        bytes: usize,
        error: alloc::Error,
    },
}

/// Validated capacities and admission policy shared by mux construction and driver claims.
#[derive(Clone, Copy)]
pub struct Plan {
    conns: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
    pub(in crate::runtime) queue: capacity::Limit<{ mux::MAX_OUTGOING_CAPACITY }>,
    bytes: capacity::Limit<{ mux::MAX_OUTGOING_BYTES }>,
    pub(in crate::runtime) opening_lifetime: Option<Positive>,
    pub(in crate::runtime) gso: Option<core::io::datagram::GsoLimits>,
}

impl Plan {
    pub fn standard() -> Self {
        let conns = capacity::Limit::fixed::<{ mux::DEFAULT_MAX_CONNS }>();
        let queue = capacity::Limit::fixed::<{ mux::DEFAULT_OUTGOING_CAP }>();
        let bytes = capacity::Limit::fixed::<{ mux::DEFAULT_OUTGOING_BYTES_CAP }>();
        Self {
            conns,
            queue,
            bytes,
            opening_lifetime: None,
            gso: None,
        }
    }

    pub fn try_new(conns: usize, queue: usize, bytes: usize) -> Result<Self, Error> {
        let Some(conns) = capacity::Limit::new(conns) else {
            return Err(Error::Connections {
                got: conns,
                max: mux::MAX_CONNECTIONS,
            });
        };
        let Some(queue) = capacity::Limit::new(queue) else {
            return Err(Error::Packets {
                got: queue,
                max: mux::MAX_OUTGOING_CAPACITY,
            });
        };
        let Some(bytes) = capacity::Limit::new(bytes) else {
            return Err(Error::Bytes {
                got: bytes,
                max: mux::MAX_OUTGOING_BYTES,
            });
        };
        Ok(Self {
            conns,
            queue,
            bytes,
            opening_lifetime: None,
            gso: None,
        })
    }

    /// Bounds each opening from its initial admission until authenticated TLS completion.
    /// Activity, handshake progress and Retry never extend this absolute lifetime.
    /// Unconfigured muxes retain their existing idle-timeout policy.
    pub const fn opening_lifetime(mut self, lifetime: Positive) -> Self {
        self.opening_lifetime = Some(lifetime);
        self
    }

    pub const fn connections(self) -> usize {
        self.conns.get()
    }

    pub(crate) const fn conns(self) -> capacity::Limit<{ mux::MAX_CONNECTIONS }> {
        self.conns
    }

    pub(crate) const fn owners(self) -> owner::Capacity {
        owner::Capacity::new(self.conns.count())
    }

    pub const fn outgoing(self) -> usize {
        self.queue.get()
    }

    pub const fn bytes(self) -> usize {
        self.bytes.get()
    }
}

const _: () = {
    assert!(mux::MAX_CONNECTIONS < usize::MAX);
    assert!(
        std::mem::size_of::<Plan>()
            == std::mem::size_of::<(
                [u32; 3],
                Option<Positive>,
                Option<core::io::datagram::GsoLimits>
            )>()
    );
};
