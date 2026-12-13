use crate::common::{Reported, manifold::client::side::Storage, route};
use dope_test::reclaim;
use std::{net, time};

use dope_core::{
    driver::{
        self,
        route::{Identity, KeyTag, table::conn::Capacity},
        settings::{self, claim::Needs, errors},
    },
    executor::session::Error,
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::domain::Local;
use dope_manifold::{
    app::{creation, env},
    client::{
        conn::engine::{Bundle, Machine},
        session::{
            self,
            codec::{Codec, staging::Buffered},
            ingress,
        },
        side::{Enabled, registry},
    },
    network::client::topology::plan,
    service::{self, bindings::failures, discover, health, sync},
    timing::Balanced,
};
use dope_net::{link::egress::Config, tcp};
use o3::{
    base::{cell::region, time::Positive},
    buffer::{resident, storage::Shared},
};

pub mod attempt;
mod listener;
pub use listener::Listener;

#[derive(Debug)]
pub enum Failure<R> {
    Layout(errors::Claim),
    Native(String),
    Install(creation::Error),
    Application(Error<R>),
    Reclaim(Result<Vec<Reported>, reclaim::Error>),
}

#[derive(Debug)]
pub enum PrepareError {
    Geometry(errors::Claim),
    Config(errors::Claim),
    Retry(health::Error),
}

type Catalog<const N: usize = 1> =
    service::Snapshot<service::Endpoint<net::SocketAddr, net::SocketAddr>, N>;
type Pool<'d, ID, const MAX: usize, const N: usize = 1> =
    service::Pool<'d, ID, tcp::Tcp, sync::Preserve, net::SocketAddr, N, discover::Silent<MAX>>;
type Client<'d, ID, N, E, const MAX: usize> = Machine<'d, 'd, Bundle<ID, N, Pool<'d, ID, MAX>, E>>;

fn catalog<const N: usize>(address: net::SocketAddr) -> Catalog<N> {
    service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address, address),
    )
}

pub struct Side<const MAX: usize> {
    address: net::SocketAddr,
    plan: plan::Plan<KeyTag<0>, MAX, plan::Side>,
}

pub struct Connector<const MAX: usize> {
    address: net::SocketAddr,
    base: time::Duration,
    max: time::Duration,
    egress: Config,
    life: Option<Positive>,
}

impl<const MAX: usize> Connector<MAX> {
    pub const fn new(address: net::SocketAddr, base: time::Duration, max: time::Duration) -> Self {
        Self {
            address,
            base,
            max,
            egress: Config::DEFAULT,
            life: None,
        }
    }

    pub const fn egress(mut self, config: Config) -> Self {
        self.egress = config;
        self
    }

    pub const fn lifetime(mut self, life: Positive) -> Self {
        self.life = Some(life);
        self
    }

    pub const fn local(address: net::SocketAddr) -> Self {
        Self::new(
            address,
            time::Duration::from_millis(10),
            time::Duration::from_secs(1),
        )
    }

    fn spec(&self) -> Result<plan::Spec, PrepareError> {
        let mut spec = plan::Spec::new(self.base, self.max)
            .map_err(PrepareError::Retry)?
            .with_egress(self.egress);
        if let Some(life) = self.life {
            spec = spec.with_ttl(life);
        }
        Ok(spec)
    }

    pub fn prepare_side(
        self,
        baseline: settings::Config,
    ) -> Result<(settings::Config, Storage, Side<MAX>), PrepareError> {
        let plan = plan::Plan::<KeyTag<0>, MAX, plan::Side>::try_new(MAX, self.spec()?)
            .map_err(PrepareError::Geometry)?;
        let layout = Storage(Capacity::fixed::<MAX>());
        let storage = Needs::from_tree(&layout).map_err(PrepareError::Config)?;
        let needs = settings::Resource::include_in(&plan, storage).map_err(PrepareError::Config)?;
        let config = needs.apply_to(baseline).map_err(PrepareError::Config)?;
        Ok((
            config,
            layout,
            Side {
                address: self.address,
                plan,
            },
        ))
    }

    pub fn prepare<ID: Identity, E>(
        self,
    ) -> Result<(settings::Config, plan::Plan<ID, MAX>, Catalog), PrepareError>
    where
        E: env::Spec<Transport = tcp::Tcp>,
    {
        let catalog = catalog(self.address);
        let plan = plan::Plan::new(MAX, self.spec()?).map_err(PrepareError::Geometry)?;
        let runtime = Needs::from_tree(&plan)
            .map_err(PrepareError::Config)?
            .resolve::<E::Driver>()
            .map_err(PrepareError::Config)?;
        Ok((runtime, plan, catalog))
    }

    pub fn build<'d, ID: Identity + 'd, N, E>(
        plan: plan::Plan<ID, MAX>,
        catalog: Catalog,
        app: N,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
        domains: &'d mut (resident::Domain, resident::Domain),
    ) -> Result<Client<'d, ID, N, E, MAX>, creation::Error>
    where
        N: session::Parser<'d, 'd, E::Wire, ID, Codec: Codec<Staging = Buffered>>,
        E::Wire: wire::Spec + 'd,
        E: env::Spec<Transport = tcp::Tcp>,
        <E::Wire as wire::Spec>::Runtime<'d, 'd, ID>: Default,
    {
        let wire: <E::Wire as wire::Spec>::Runtime<'d, 'd, ID> = Default::default();
        plan.bind_local(Local::new(wire), driver, seed, domains)
            .prepare::<_, _, _, sync::Preserve, _, E, 1>(
                ingress::Plan::none(),
                failures::Root,
                app,
                catalog,
                driver,
            )
    }
}

type SideEnv = env::Bundle<tcp::Tcp, wire::Identity, Balanced>;
type Registry<'a, 'd> = &'a registry::Table<'d, Shared>;
type SideClient<'a, 'd, N, const MAX: usize> = Machine<
    'd,
    'd,
    Bundle<KeyTag<0>, N, Pool<'d, KeyTag<0>, MAX, 16>, SideEnv, Enabled<Registry<'a, 'd>>>,
>;

impl<const MAX: usize> Side<MAX> {
    pub fn build<'a, 'd, N>(
        self,
        registry: Registry<'a, 'd>,
        app: N,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ((), ())>,
        domains: &'d mut (resident::Domain, resident::Domain),
    ) -> Result<SideClient<'a, 'd, N, MAX>, creation::Error>
    where
        N: session::Parser<'d, 'd, wire::Identity, KeyTag<0>, Codec: Codec<Staging = Buffered>>,
    {
        self.plan
            .bind_local(wire::Identity, driver, route(seed), domains)
            .prepare::<_, _, _, _, sync::Preserve, _, SideEnv, 16>(
                ingress::Plan::none(),
                failures::Root,
                app,
                Enabled::new(registry),
                catalog(self.address),
                driver,
            )
    }
}
