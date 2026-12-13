use dope::core::driver::schedule::ready::node::owner;
use dope::core::io::datagram;
use o3::alloc;
use o3::base::time::Positive;
use o3::depot::capacity;

use crate::wire::packet::long::retry;
use crate::{
    conn::{id, life::accept},
    errors,
    runtime::{
        mux,
        routing::{Plain, lb},
    },
    stream::{self, release::Sink},
};
use dope::core::driver;
use mux::{handler, router};
use std::pin::Pin;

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
    Steering(lb::Error),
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
    pub(in crate::runtime) gso: Option<datagram::GsoLimits>,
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

    pub fn bind<'d, const ID: u8, H>(
        self,
        handler: H,
        server: Option<accept::Authority<ID>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<router::Owned<'d, H, ID>, Failure>
    where
        H: handler::Handler<'d, ID, Vec<u8>>,
        for<'h> Pin<&'h mut H>: Sink<id::Handle<id::Driver<'d>, ID>>,
    {
        Ok(router::Owned {
            router: self.router(handler, server, driver)?,
            clock: driver.driver_ref().clock(),
        })
    }

    pub(in crate::runtime) fn router<'d, const ID: u8, H, B>(
        self,
        handler: H,
        server: Option<accept::Authority<ID>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<router::Router<'d, H, ID, B>, Failure>
    where
        B: stream::Recv,
        H: handler::Handler<'d, ID, B>,
    {
        let (state, server) = router::State::try_new(self, driver, Plain, server)?;
        Ok(router::Router {
            state,
            server,
            handler,
        })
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
            == std::mem::size_of::<([u32; 3], Option<Positive>, Option<datagram::GsoLimits>)>()
    );
};
