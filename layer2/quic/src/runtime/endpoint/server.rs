use crate::proto::datagram;
use crate::runtime::endpoint::owner;
use std::net;

use dope::core::driver;
use dope::manifold::network::datagram::Source;

use crate::conn::id;
use crate::conn::life::{accept, options};
use crate::errors;
use crate::runtime::endpoint::{self, config};
use crate::runtime::mux::handler;
use crate::runtime::receive;
use crate::{
    proto::{early, param},
    runtime::routing,
};
use handler::hook::{
    set::Dispatch,
    wire::{cert, packet},
};

/// Single-use server auth and receive resource plan.
#[must_use = "a server plan must be consumed by one endpoint binding"]
pub struct Plan<
    'g,
    const ID: u8,
    R: receive::Policy = receive::Retained,
    L: routing::LocalRoute = routing::Plain,
> {
    bind: Source<'g>,
    route: L,
    source: rustls::ServerConfig,
    connection: options::Options,
    early: Option<early::ReplayCap>,
    endpoint: endpoint::Plan<ID, R>,
}

impl<const ID: u8, R: receive::Policy> Plan<'static, ID, R> {
    pub fn new(
        bind: net::SocketAddr,
        source: rustls::ServerConfig,
        opts: options::Options,
        config: config::Config,
    ) -> Result<Self, endpoint::PlanError> {
        let ep = endpoint::Plan::new(config).map_err(endpoint::PlanError::Config)?;
        Ok(Self::from_parts(
            Source::Bind(bind),
            routing::Plain,
            source,
            opts,
            ep,
        ))
    }

    pub fn from_params(
        bind: net::SocketAddr,
        source: rustls::ServerConfig,
        params: param::Set,
        config: config::Config,
    ) -> Result<Self, endpoint::PlanError> {
        let opts = options::Options::try_from(params)
            .map_err(errors::Connect::Options)
            .map_err(endpoint::PlanError::Connection)?;
        Self::new(bind, source, opts, config)
    }

    pub fn with_early(
        bind: net::SocketAddr,
        source: rustls::ServerConfig,
        opts: options::Options,
        cap: early::ReplayCap,
        config: config::Config,
    ) -> Result<Self, endpoint::PlanError> {
        let mut plan = Self::new(bind, source, opts, config)?;
        plan.early = Some(cap);
        Ok(plan)
    }

    pub fn single(
        bind: routing::Single,
        source: rustls::ServerConfig,
        opts: options::Options,
        config: config::Config,
    ) -> Result<Plan<'static, ID, R, routing::SingleRoute>, endpoint::PlanError> {
        let ep = endpoint::Plan::single(config, &bind).map_err(endpoint::PlanError::Config)?;
        let (address, route) = bind.into_parts();
        Ok(Plan::from_parts(
            Source::Bind(address),
            route,
            source,
            opts,
            ep,
        ))
    }

    /// Consumes one routed socket and owns its TLS authority through endpoint retirement.
    pub fn routed<'g>(
        bind: routing::Binding<'g>,
        source: rustls::ServerConfig,
        opts: options::Options,
        config: config::Config,
    ) -> Result<Plan<'g, ID, R, routing::Routed>, endpoint::PlanError> {
        let ep = endpoint::Plan::routed(config, &bind).map_err(endpoint::PlanError::Config)?;
        let (lease, route) = bind.into_parts();
        Ok(Plan::from_parts(
            Source::Adopt(lease),
            route,
            source,
            opts,
            ep,
        ))
    }
}

impl<'g, const ID: u8, R: receive::Policy, L: routing::LocalRoute> Plan<'g, ID, R, L> {
    /// Enables segmentation before this server admits traffic; the default is off.
    pub fn enable_gso(mut self) -> Result<Self, crate::runtime::mux::manage::GsoError> {
        self.endpoint.config.capacity.gso = Some(crate::runtime::mux::manage::gso_limits()?);
        Ok(self)
    }

    fn from_parts(
        bind: Source<'g>,
        route: L,
        source: rustls::ServerConfig,
        mut opts: options::Options,
        ep: endpoint::Plan<ID, R>,
    ) -> Self {
        opts.cap_udp(ep.packet());
        Self {
            bind,
            route,
            source,
            connection: opts,
            early: None,
            endpoint: ep,
        }
    }

    pub fn bind<'pool, 'd, H>(
        self,
        events: H,
        driver: &mut driver::Local<'d>,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Idle, owner::Owned<L>, datagram::Sealed<'pool>>
    where
        'g: 'd,
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        H: cert::Sink<ID, id::Driver<'d>>,
        <H::Events as Dispatch<'d, H, ID, R::Buffer<'d>, id::Driver<'d>>>::Packet:
            packet::Mode<'d, H, ID, R::Buffer<'d>, id::Driver<'d>, Output = ()>,
    {
        let socket = self.prepare(driver)?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
            endpoint::Idle::new(),
        ))
    }

    pub fn binding<'d>(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        driver::Binding::new(driver.timer(), self.endpoint.owners())
    }

    pub fn prepare<'pool, 'd, H>(
        self,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        owner::Socket<'d, ID, H, R::Buffer<'d>, owner::Owned<L>, datagram::Sealed<'pool>>,
        endpoint::BindError,
    >
    where
        'g: 'd,
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
    {
        let auth = accept::Authority::from_parts(self.source, self.connection, self.early)
            .map_err(endpoint::BindError::Connection)?;
        let state = self
            .endpoint
            .mux()
            .bind(driver, self.route, Some(auth))
            .map_err(endpoint::BindError::Mux)?;
        self.endpoint
            .open::<H, owner::Owned<L>, _>(self.bind, driver, state)
    }
}

impl<const ID: u8, R: receive::Policy, L: routing::LocalRoute> AsRef<endpoint::Plan<ID, R>>
    for Plan<'_, ID, R, L>
{
    fn as_ref(&self) -> &endpoint::Plan<ID, R> {
        &self.endpoint
    }
}

const _: () = {
    assert!(
        std::mem::size_of::<Plan<0, receive::Copied>>()
            == std::mem::size_of::<Plan<0, receive::Retained>>()
    );
};
