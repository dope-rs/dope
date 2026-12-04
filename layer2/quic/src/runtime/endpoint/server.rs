use crate::proto::datagram;
use crate::runtime::endpoint::owner;
use std::net;

use dope::core::driver;
use dope::manifold::network::datagram::Source;
use o3::depot::capacity;

use crate::conn::id;
use crate::conn::life::{accept, options};
use crate::errors;
use crate::runtime::endpoint::{self, config, udp};
use crate::runtime::mux::{handler, manage};
use crate::runtime::receive;
use crate::{
    proto::{early, param},
    runtime::routing,
};

/// Single-use server auth and receive resource plan.
#[must_use = "a server plan must be consumed by one endpoint binding"]
pub struct Plan<
    'g,
    const ID: u8,
    R: receive::Policy = receive::Retained,
    L: routing::LocalRoute = routing::Plain,
    U = udp::Off,
> {
    udp: U,
    bind: Source<'g>,
    route: L,
    source: rustls::ServerConfig,
    connection: options::Options,
    early: Option<capacity::Limit<{ early::CAPACITY }>>,
    endpoint: endpoint::Plan<ID, R>,
}

impl<'g, const ID: u8, R: receive::Policy> Plan<'g, ID, R> {
    pub fn with_udp<U: udp::Protocol>(self, udp: U) -> Plan<'g, ID, R, routing::Plain, U> {
        Plan {
            udp,
            bind: self.bind,
            route: self.route,
            source: self.source,
            connection: self.connection,
            early: self.early,
            endpoint: self.endpoint,
        }
    }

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
        cap: capacity::Limit<{ early::CAPACITY }>,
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
    ) -> Result<Plan<'g, ID, R, routing::SingleRoute>, endpoint::PlanError> {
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
    pub fn routed(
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
    fn from_parts(
        bind: Source<'g>,
        route: L,
        source: rustls::ServerConfig,
        mut opts: options::Options,
        ep: endpoint::Plan<ID, R>,
    ) -> Self {
        opts.cap_udp(ep.packet());
        Self {
            udp: udp::Off,
            bind,
            route,
            source,
            connection: opts,
            early: None,
            endpoint: ep,
        }
    }
}

impl<'g, const ID: u8, R: receive::Policy, L: routing::LocalRoute, U: udp::Protocol>
    Plan<'g, ID, R, L, U>
{
    /// Enables segmentation before this server admits traffic; the default is off.
    pub fn enable_gso(mut self) -> Result<Self, manage::GsoError> {
        self.endpoint.config.capacity.gso = Some(manage::gso_limits()?);
        Ok(self)
    }

    pub fn bind<'pool, 'd, H>(
        self,
        events: H,
        driver: &mut driver::Local<'d>,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Idle, owner::Owned<L>, datagram::Sealed<'pool>, U>
    where
        'g: 'd,
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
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
        owner::Socket<'d, ID, H, R::Buffer<'d>, owner::Owned<L>, datagram::Sealed<'pool>, U>,
        endpoint::BindError,
    >
    where
        'g: 'd,
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
    {
        let auth = accept::Authority::from_parts(self.source, self.connection, self.early)
            .map_err(endpoint::BindError::Connection)?;
        self.endpoint.open::<H, owner::Owned<L>, _, _>(
            self.bind,
            self.udp,
            driver,
            self.route,
            Some(auth),
        )
    }
}

impl<const ID: u8, R: receive::Policy, L: routing::LocalRoute, U> AsRef<endpoint::Plan<ID, R>>
    for Plan<'_, ID, R, L, U>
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
