use crate::proto::datagram;
use std::net;

use o3::depot::capacity;

use dope::core::driver;

use crate::conn::id;
use crate::runtime::endpoint::{self, config, owner, udp};
use crate::runtime::mux::{self, app, auth, handler};
use crate::runtime::receive;
use crate::runtime::routing;

/// Single-use client socket and resource plan.
#[must_use = "a client plan must be consumed by one endpoint binding"]
pub struct Plan<const ID: u8, R: receive::Policy = receive::Copied, U = udp::Off> {
    udp: U,
    bind: net::SocketAddr,
    endpoint: endpoint::Plan<ID, R>,
}

impl<const ID: u8, R: receive::Policy> Plan<ID, R> {
    pub fn new(bind: net::SocketAddr, config: config::Config) -> Result<Self, config::Error> {
        Ok(Self {
            udp: udp::Off,
            bind,
            endpoint: endpoint::Plan::new(config)?,
        })
    }

    pub fn with_udp<U: udp::Protocol>(self, udp: U) -> Plan<ID, R, U> {
        Plan {
            udp,
            bind: self.bind,
            endpoint: self.endpoint,
        }
    }

    pub(crate) const fn capacity(&self) -> capacity::Limit<{ mux::MAX_CONNECTIONS }> {
        self.endpoint.capacity.conns()
    }
}

impl<const ID: u8, R: receive::Policy, U> AsRef<endpoint::Plan<ID, R>> for Plan<ID, R, U> {
    fn as_ref(&self) -> &endpoint::Plan<ID, R> {
        &self.endpoint
    }
}

impl<const ID: u8, R: receive::Policy, U: udp::Protocol> Plan<ID, R, U> {
    pub fn bind<'pool, 'd, H, M>(
        self,
        events: H,
        driver: &mut driver::Local<'d>,
        seed: endpoint::Seed<'d, ID>,
        domains: &'d mut endpoint::Domains,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Idle, M, datagram::Sealed<'pool>, U>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        M: owner::Binding<'d, ID>,
        M::Mode: auth::Mode<'d, ID, LocalRoute = routing::Plain, Random = <auth::Owned<routing::Plain, id::Driver<'d>> as auth::Mode<'d, ID>>::Random>,
{
        let socket = self.endpoint.open::<H, M, _, _>(
            self.bind,
            self.udp,
            driver,
            routing::Plain,
            None,
            (seed, domains),
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
            endpoint::Idle::new(),
        ))
    }

    pub fn bind_app<'pool, 'd, H, A>(
        self,
        events: H,
        app: A,
        driver: &mut driver::Local<'d>,
        seed: endpoint::Seed<'d, ID>,
        domains: &'d mut endpoint::Domains,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Run<A>, owner::Owned, datagram::Sealed<'pool>, U>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        A: app::Driver<'d, H, ID, R::Buffer<'d>>,
    {
        let socket = self.endpoint.open::<H, owner::Owned, _, _>(
            self.bind,
            self.udp,
            driver,
            routing::Plain,
            None,
            (seed, domains),
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
            endpoint::Run::new(app),
        ))
    }
}

const _: () = {
    assert!(
        std::mem::size_of::<Plan<0, receive::Copied>>()
            == std::mem::size_of::<Plan<0, receive::Retained>>()
    );
};
