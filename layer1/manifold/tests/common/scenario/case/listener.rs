use std::{fmt::Debug, marker, net, time::Duration};

use dope_core::{
    driver::{
        route::{Identity, table::conn},
        settings::errors,
    },
    executor::session::{Completion, Session},
    io::socket,
};
use dope_manifold::{
    app::{env, env::quota, receive},
    network::listener::{self, config, handler, topology::Layout},
};
use dope_manifold::network::connection::pool::change;
use dope_net::tcp;
use dope_manifold::network::wire::domain;
use dope_runtime::random;
use dope_test::reclaim::Reports;

use crate::common::scenario::{Runtime, TcpCase};

const DEFAULT_DIRECT_FLIGHTS: usize = 256;

pub struct Listener<I = receive::Borrowed> {
    per_ip: Option<quota::PerIp>,
    connections: conn::Capacity,
    direct_flights: Option<config::Flights>,
    egress: dope_net::link::egress::Config,
    stream: tcp::StreamConfig,
    transport: tcp::Config,
    pub(crate) bound: Option<socket::Listener>,
    connection_lifetime: Option<handler::Lifetime>,
    input: marker::PhantomData<fn() -> I>,
}

impl<I> Listener<I> {
    pub fn new<const COUNT: usize>(spec: tcp::Config) -> Self {
        Self {
            per_ip: None,
            connections: conn::Capacity::fixed::<COUNT>(),
            direct_flights: None,
            egress: dope_net::link::egress::Config::DEFAULT,
            stream: Default::default(),
            transport: spec,
            bound: None,
            connection_lifetime: None,
            input: marker::PhantomData,
        }
    }

    pub fn per_ip(mut self, limit: quota::PerIp) -> Self {
        self.per_ip = Some(limit);
        self
    }

    pub fn stream(mut self, stream: tcp::StreamConfig) -> Self {
        self.stream = stream;
        self
    }

    pub fn direct(mut self, count: usize) -> Self {
        self.direct_flights = Some(count.into());
        self
    }

    pub fn minimal(mut self) -> Self {
        self.direct_flights = Some(config::Flights::Minimum);
        self
    }

    pub const fn egress(mut self, config: dope_net::link::egress::Config) -> Self {
        self.egress = config;
        self
    }

    pub const fn lifetime(mut self, life: handler::Lifetime) -> Self {
        self.connection_lifetime = Some(life);
        self
    }

    fn config(&self) -> config::Prepared<tcp::Tcp> {
        let flights = match self.direct_flights {
            Some(flights) => flights,
            None => self
                .connections
                .entries()
                .get()
                .min(DEFAULT_DIRECT_FLIGHTS)
                .into(),
        };
        config::Prepared {
            connections: self.connections,
            direct_flights: flights,
            bind: net::SocketAddr::from(([127, 0, 0, 1], 0)),
            backlog: socket::Backlog::fixed::<128>(),
            stream: self.stream,
            per_ip: self.per_ip,
            transport: self.transport,
            egress: self.egress,
        }
    }

    pub fn runtime<ID: Identity, E>(&self) -> Result<Runtime, errors::Claim>
    where
        E: env::Spec<Transport = tcp::Tcp>,
        I: receive::Mode<E::Wire> + receive::Resources,
    {
        Runtime::try_for_plan::<E::Driver, _>(&Layout::<ID, I>::new(self.connections))
    }

    pub fn into_install<'w, ID: Identity, E, W>(
        self,
        wire: W,
    ) -> listener::Install<'w, ID, E, domain::Local<W>>
    where
        E: env::Spec<Transport = tcp::Tcp>,
    {
        let config = self.config();
        let mut install =
            listener::Install::new(config, domain::Local::new(wire)).with_bound(self.bound);
        if let Some(life) = self.connection_lifetime {
            install = install.with_life(life);
        }
        install
    }

    pub fn run<'scope, 'life: 'scope, 'd: 'life, ID: Identity + 'd, A, E, W, R: Debug>(
        self,
        mut session: Session<'scope, 'life, 'd, (), Reports<1>>,
        app: A,
        wire: W,
        body: impl for<'watch, 'app> FnOnce(
            &mut TcpCase<'app, 'life, 'd, listener::Listener<'watch, 'd, 'd, ID, A, E>>,
        ) -> R,
    ) -> R
    where
        E: env::Spec<Transport = tcp::Tcp, Wire = A::Wire>,
        A: handler::Application<'d, 'd, ID, Input = I>,
        I: receive::Resources,
        for<'watch> listener::Listener<'watch, 'd, 'd, ID, A, E>:
            dope_core::executor::raw::App<'d>,
        domain::Local<W>: change::Prepare<'d, 'd, ID, E::Wire>,
    {
        let install = self.into_install::<ID, E, _>(wire);
        let hash = random::HashState::new(
            &session.driver(),
            listener::Domain::for_listener(ID::ID.raw()),
        );
        let watch = listener::Watch::new();
        let prepared = install
            .prepare::<_, _, _>(hash, &mut session.driver())
            .expect("native preparation");
        let native = prepared
            .build(app, &watch, &mut session.driver())
            .expect("native preparation");
        let mut completion = Completion::new();
        session
            .with_quiesce(
                &mut completion,
                native,
                Duration::from_secs(2),
                |mut app| {
                    let addr = app.inspect().local_addr();
                    body(&mut TcpCase::new(app, addr))
                },
            )
            .expect("application lifecycle")
    }
}
