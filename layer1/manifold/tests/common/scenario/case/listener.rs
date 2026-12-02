use std::{marker, net};

use dope_core::{
    driver::{
        self,
        route::{Identity, table::conn},
        settings::{self, claim::Needs, errors},
    },
    io::socket,
};
use dope_manifold::network::connection::pool::change;
use dope_manifold::network::wire::domain;
use dope_manifold::{
    app::{env, env::quota, receive},
    network::listener::{self, config, handler, topology::Layout},
};
use dope_net::tcp;
use dope_runtime::random;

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

    pub fn build<'watch, 'd, ID: Identity + 'd, A, E, W>(
        self,
        app: A,
        wire: W,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
    ) -> listener::Listener<'watch, 'd, 'd, ID, A, E>
    where
        E: env::Spec<Transport = tcp::Tcp, Wire = A::Wire>,
        A: handler::Application<'d, 'd, ID, Input = I>,
        I: receive::Resources,
        domain::Local<W, E::Wire>: change::Prepare<'d, 'd, ID, E::Wire>,
    {
        let install = self.into_install::<ID, E, _>(wire);
        let hash = random::HashState::new(driver, listener::Domain::for_listener(ID::ID.raw()));
        let prepared = install
            .prepare::<_, _, _>(hash, driver)
            .expect("native preparation");
        prepared
            .build(app, watch, driver)
            .expect("native preparation")
    }

    pub fn check<E, A, W>(
        self,
        application: A,
        wire: W,
        run: impl for<'app, 'env, 'watch, 'd> FnOnce(
            &mut dope_core::executor::session::App<
                'app,
                'env,
                'd,
                listener::Listener<'watch, 'd, 'd, driver::route::KeyTag<0>, A, E>,
                dope_test::reclaim::Reports<1>,
            >,
        ),
    ) where
        E: env::Spec<Transport = tcp::Tcp>,
        for<'d> A:
            handler::Application<'d, 'd, driver::route::KeyTag<0>, Input = I, Wire = E::Wire>,
        I: receive::Resources + receive::Mode<E::Wire>,
        for<'d> domain::Local<W, E::Wire>:
            change::Prepare<'d, 'd, driver::route::KeyTag<0>, E::Wire>,
        for<'watch, 'd> listener::Listener<'watch, 'd, 'd, driver::route::KeyTag<0>, A, E>:
            dope_core::executor::raw::App<'d>,
    {
        let config = self
            .settings::<driver::route::KeyTag<0>, E>()
            .expect("listener layout");
        let mut reports = dope_test::reclaim::Reports::new(
            config,
            [<driver::route::FrameworkTag<driver::route::kind::Any>
                as driver::route::Tag>::ROUTE],
        );
        dope_test::run_with(config, (), (), &mut reports, |(), _, session| {
            let watch = listener::Watch::new();
            let native = self.build::<driver::route::KeyTag<0>, _, E, _>(
                application,
                wire,
                &watch,
                session.driver(),
            );
            session
                .with_quiesce(native, std::time::Duration::from_secs(2), run)
                .expect("application lifecycle")
        });
        crate::common::manifold::client::assert_reclaimed(&reports);
    }
}
