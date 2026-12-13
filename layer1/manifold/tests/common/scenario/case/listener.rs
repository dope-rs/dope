use o3::base::cell::region;
use {
    crate::common::scenario::case::Failure,
    dope_core::{
        driver::{
            self,
            route::{FrameworkTag, Identity, KeyTag, Tag, kind, table::conn},
            settings::{self, claim::Needs, errors},
        },
        executor::{
            self,
            session::{self, PROPAGATE},
        },
        io::socket,
    },
    dope_manifold::{
        app::{
            creation,
            env::{self, quota},
            receive,
        },
        network::{
            conn::pool::change,
            listener::{
                self, config, handler, native,
                topology::{Bundle, Install, Layout},
            },
            wire::domain,
        },
    },
    dope_net::{link::egress, tcp, unix},
    dope_runtime::random,
    dope_test::{harness::Executor, reclaim::Reports},
    std::{marker, net, time::Duration},
};

const DEFAULT_DIRECT_FLIGHTS: usize = 256;

pub struct Listener<
    I = receive::Delivery<receive::Borrowed, false, false>,
    T: dope_net::Listen<Prepared: quota::Family> = tcp::Tcp,
> {
    config: config::Prepared<T>,
    pub(crate) bound: Option<T::BoundListener>,
    connection_lifetime: Option<handler::Lifetime>,
    pub(crate) timing: handler::Timing,
    input: marker::PhantomData<fn() -> I>,
}

impl<I, T: dope_net::Listen<Addr = net::SocketAddr, Prepared = socket::Inet>> Listener<I, T> {
    pub fn new<const COUNT: usize>(spec: T::ListenerConfig) -> Self {
        let conns = conn::Capacity::fixed::<COUNT>();
        Self {
            config: config::Prepared {
                connections: conns,
                direct_flights: conns.entries().get().min(DEFAULT_DIRECT_FLIGHTS).into(),
                bind: net::SocketAddr::from(([127, 0, 0, 1], 0)),
                backlog: socket::Backlog::fixed::<128>(),
                stream: Default::default(),
                per_ip: None,
                transport: spec,
                egress: egress::Config::DEFAULT,
            },
            bound: None,
            connection_lifetime: None,
            timing: handler::Timing::Disabled,
            input: marker::PhantomData,
        }
    }

    pub fn per_ip(mut self, limit: quota::PerIp) -> Self {
        self.config.per_ip = Some(limit);
        self
    }

    pub fn stream(mut self, stream: T::StreamConfig) -> Self {
        self.config.stream = stream;
        self
    }
}

impl<I> Listener<I, unix::Unix> {
    pub fn unix<const COUNT: usize>(bind: socket::Unix) -> Self {
        let conns = conn::Capacity::fixed::<COUNT>();
        Self {
            config: config::Prepared {
                connections: conns,
                direct_flights: conns.entries().get().min(DEFAULT_DIRECT_FLIGHTS).into(),
                bind,
                backlog: socket::Backlog::fixed::<128>(),
                stream: Default::default(),
                per_ip: (),
                transport: (),
                egress: egress::Config::DEFAULT,
            },
            bound: None,
            connection_lifetime: None,
            timing: handler::Timing::Disabled,
            input: marker::PhantomData,
        }
    }
}

impl<I, T: dope_net::Listen<Prepared: quota::Family>> Listener<I, T> {
    pub fn direct(mut self, count: usize) -> Self {
        self.config.direct_flights = count.into();
        self
    }

    pub fn minimal(mut self) -> Self {
        self.config.direct_flights = config::Flights::Minimum;
        self
    }

    pub const fn egress(mut self, config: egress::Config) -> Self {
        self.config.egress = config;
        self
    }

    pub const fn lifetime(mut self, life: handler::Lifetime) -> Self {
        self.connection_lifetime = Some(life);
        self
    }

    pub fn settings<ID: Identity, E>(&self) -> Result<settings::Config, errors::Claim>
    where
        E: env::Spec<Transport = T>,
        I: receive::Mode<E::Wire> + receive::Resources,
    {
        Needs::from_tree(&Layout::<ID, I, E::Native>::new(self.config.connections))?
            .resolve::<E::Driver>()
    }

    pub fn into_install<'w, ID: Identity, E, W>(
        self,
        wire: W,
    ) -> Install<'w, ID, E, domain::Local<W, E::Wire>>
    where
        E: env::Spec<Transport = T>,
    {
        let mut install = Install::select(self.config, domain::Local::new(wire), self.bound)
            .with_timing(self.timing);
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
        seed: region::Seed<'d, ID::Path>,
        domains: &'d mut I::Domains,
    ) -> Result<listener::Listener<'watch, 'd, 'd, Bundle<ID, A, E>>, creation::Error>
    where
        E: env::Spec<Transport = T>,
        A: handler::Application<'d, 'd, ID, Input = I, Native = E::Native, Wire = E::Wire>,
        A::Peer: handler::For<T::Prepared>,
        E::Native: native::Listen<T>,
        I: receive::Resources + receive::Mode<E::Wire>,
        domain::Local<W, E::Wire>: change::Prepare<'d, 'd, ID, E::Wire>,
    {
        let install = self.into_install::<ID, E, _>(wire);
        let hash = random::HashState::new(driver, listener::Domain::for_listener(ID::ID.raw()));
        install
            .prepare::<_, _, _>(hash, driver, seed)?
            .build(app, watch, driver, domains)
    }

    pub fn run<E, A, W, R>(
        self,
        app: A,
        wire: W,
        run: impl for<'app, 'env, 'watch, 'd> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                listener::Listener<'watch, 'd, 'd, Bundle<KeyTag<0>, A, E>>,
                Reports<1>,
            >,
        ) -> R,
    ) -> Result<R, Failure<R>>
    where
        E: env::Spec<Transport = T>,
        for<'d> A:
            handler::Application<'d, 'd, KeyTag<0>, Input = I, Wire = E::Wire, Native = E::Native>,
        for<'d> <A as handler::Application<'d, 'd, KeyTag<0>>>::Peer: handler::For<T::Prepared>,
        E::Native: native::Listen<T>,
        I: receive::Resources + receive::Mode<E::Wire>,
        for<'d> domain::Local<W, E::Wire>: change::Prepare<'d, 'd, KeyTag<0>, E::Wire>,
        for<'watch, 'd> listener::Listener<'watch, 'd, 'd, Bundle<KeyTag<0>, A, E>>:
            executor::raw::App<'d>,
    {
        let config = self.settings::<KeyTag<0>, E>().map_err(Failure::Layout)?;
        let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let output = Executor((), config)
            .try_run(&mut reports, |session, domains, seed| {
                let watch = listener::Watch::new();
                let native = self.try_build::<KeyTag<0>, _, E, _>(
                    app,
                    wire,
                    &watch,
                    session.driver(),
                    crate::common::route(seed),
                    domains,
                )?;
                Ok::<_, creation::Error>(PROPAGATE.run(
                    session,
                    native,
                    Duration::from_secs(2),
                    run,
                ))
            })
            .map_err(Failure::Native)?
            .map_err(Failure::Install)?
            .map_err(Failure::Application)?;
        match reports.into_events() {
            Ok(events) if events.is_empty() => Ok(output),
            events => Err(Failure::Reclaim(events)),
        }
    }
}
