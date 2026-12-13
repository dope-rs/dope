use std::net;

use o3::{buffer::pool::borrowed::Frozen, depot::capacity};

use dope::core::driver;

use crate::conn::id;
use crate::runtime::endpoint::{self, config, owner, udp};
use crate::runtime::mux::auth::{Mode, Owned};
use crate::runtime::mux::{self, app, handler};
use crate::runtime::receive;
use crate::runtime::routing;

/// Single-use client socket and resource plan.
#[must_use = "a client plan must be consumed by one endpoint binding"]
pub struct Plan<
    const ID: u8,
    R: receive::Policy = receive::Copied,
    U = udp::Off,
    S: routing::Socket = net::SocketAddr,
> {
    udp: U,
    bind: S,
    endpoint: endpoint::Plan<ID, R>,
}

impl<const ID: u8, R: receive::Policy, S: routing::Socket> Plan<ID, R, udp::Off, S> {
    pub fn new(bind: S, config: config::Config) -> Result<Self, config::Error> {
        Ok(Self {
            udp: udp::Off,
            endpoint: endpoint::Plan::for_socket(config, &bind)?,
            bind,
        })
    }

    pub fn with_udp<U: udp::Protocol>(self, udp: U) -> Plan<ID, R, U, S> {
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

impl<const ID: u8, R: receive::Policy, U, S: routing::Socket> AsRef<endpoint::Plan<ID, R>>
    for Plan<ID, R, U, S>
{
    fn as_ref(&self) -> &endpoint::Plan<ID, R> {
        &self.endpoint
    }
}

impl<const ID: u8, R: receive::Policy, U: udp::Protocol, S: routing::Socket> Plan<ID, R, U, S> {
    pub fn bind<'pool: 'd, 'd, H, M>(
        self,
        events: H,
        driver: &mut driver::Local<'d>,
        seed: endpoint::Seed<'d, ID>,
        domains: &'d mut endpoint::Domains,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Idle, M, Frozen<'pool>, U>
    where
        S: routing::Socket<Route = <M::Mode as Mode<'d, ID>>::LocalRoute> + 'd,
        endpoint::Packet<U>: 'd,
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        M: owner::Binding<'d, ID>,
        M::Mode:
            Mode<'d, ID, Random = <Owned<routing::Plain, id::Driver<'d>> as Mode<'d, ID>>::Random>,
    {
        let routing::Parts(source, route) = self.bind.into_parts();
        let socket = self.endpoint.open::<H, M, _, _>(
            source,
            self.udp,
            driver,
            route,
            None,
            (seed, domains),
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
            endpoint::Idle::new(),
        ))
    }

    pub fn bind_app<'pool: 'd, 'd, H, A>(
        self,
        events: H,
        app: A,
        driver: &mut driver::Local<'d>,
        seed: endpoint::Seed<'d, ID>,
        domains: &'d mut endpoint::Domains,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Run<A>, owner::Owned<S::Route>, Frozen<'pool>, U>
    where
        S: 'd,
        endpoint::Packet<U>: 'd,
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        A: app::Driver<'d, H, ID, R::Buffer<'d>>,
    {
        let routing::Parts(source, route) = self.bind.into_parts();
        let socket = self.endpoint.open::<H, owner::Owned<S::Route>, _, _>(
            source,
            self.udp,
            driver,
            route,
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
