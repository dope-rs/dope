use std::{convert::Infallible, marker, net, time::Duration};

use dope_core::{
    driver::{
        self,
        life::creation::Cause,
        route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn},
        settings::{self, claim::Needs, errors},
    },
    executor::{
        self, Build as _,
        session::{self, Session},
    },
    io::socket,
};
use dope_manifold::{
    app::{creation, env, env::quota, receive},
    network::{
        connection::pool::change,
        listener::{self, config, handler, topology::Layout},
        wire::domain,
    },
};
use dope_net::{link::egress, tcp};
use dope_runtime::random;
use dope_test::reclaim::Reports;

use crate::common::scenario::case::Failure;

const DEFAULT_DIRECT_FLIGHTS: usize = 256;

pub struct Listener<I = receive::Borrowed> {
    per_ip: Option<quota::PerIp>,
    connections: conn::Capacity,
    direct_flights: Option<config::Flights>,
    egress: egress::Config,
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
            egress: egress::Config::DEFAULT,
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

    pub const fn egress(mut self, config: egress::Config) -> Self {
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

    pub fn settings<ID: Identity, E>(&self) -> Result<settings::Config, errors::Claim>
    where
        E: env::Spec<Transport = tcp::Tcp>,
        I: receive::Mode<E::Wire> + receive::Resources,
    {
        Needs::from_tree(&Layout::<ID, I>::new(self.connections))?.resolve::<E::Driver>()
    }

    pub fn into_install<'w, ID: Identity, E, W>(
        self,
        wire: W,
    ) -> listener::Install<'w, ID, E, domain::Local<W, E::Wire>>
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

    pub fn try_build<'watch, 'd, ID: Identity + 'd, A, E, W>(
        self,
        app: A,
        wire: W,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<listener::Listener<'watch, 'd, 'd, ID, A, E>, creation::Error>
    where
        E: env::Spec<Transport = tcp::Tcp, Wire = A::Wire>,
        A: handler::Application<'d, 'd, ID, Input = I>,
        I: receive::Resources,
        domain::Local<W, E::Wire>: change::Prepare<'d, 'd, ID, E::Wire>,
    {
        let install = self.into_install::<ID, E, _>(wire);
        let hash = random::HashState::new(driver, listener::Domain::for_listener(ID::ID.raw()));
        install
            .prepare::<_, _, _>(hash, driver)?
            .build(app, watch, driver)
    }

    pub fn try_run<E, A, W>(
        self,
        app: A,
        wire: W,
        run: impl for<'app, 'env, 'watch, 'd> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E>,
                Reports<1>,
            >,
        ),
        finish: impl for<'e> FnOnce(Result<Result<(), Failure<()>>, Cause<'e, &'e Infallible>>),
    ) -> Result<Reports<1>, errors::Claim>
    where
        E: env::Spec<Transport = tcp::Tcp>,
        for<'d> A: handler::Application<'d, 'd, KeyTag<0>, Input = I, Wire = E::Wire>,
        I: receive::Resources + receive::Mode<E::Wire>,
        for<'d> domain::Local<W, E::Wire>: change::Prepare<'d, 'd, KeyTag<0>, E::Wire>,
        for<'watch, 'd> listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E>: executor::raw::App<'d>,
    {
        let config = self.settings::<KeyTag<0>, E>()?;
        let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let watch = listener::Watch::new();
                let native = self
                    .try_build::<KeyTag<0>, _, E, _>(app, wire, &watch, session.driver())
                    .map_err(Failure::Install)?;
                Session::run_for(session, native, Duration::from_secs(2), run)
                    .map_err(Failure::Application)
            },
            finish,
        );
        Ok(reports)
    }
}
