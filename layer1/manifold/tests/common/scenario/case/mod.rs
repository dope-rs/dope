use crate::common::Reported;
use dope_test::reclaim;
use std::{net, time};

use dope_core::{
    driver::{
        self,
        route::Identity,
        settings::{self, claim::Needs, errors},
    },
    executor::session::Error,
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::domain::Local;
use dope_manifold::{
    app::{creation, env},
    client::{
        conn::engine::Machine,
        session::{
            self,
            codec::{Codec, staging::Buffered},
            ingress,
        },
    },
    network::client::topology::plan,
    service::{self, bindings::failures, discover, health, sync},
};
use dope_net::{link::egress::Config, tcp};
use dope_runtime::random;
use o3::{
    base::{cell::region, time::Positive},
    buffer::resident,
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

type Catalog = service::Snapshot<service::Endpoint<net::SocketAddr, net::SocketAddr>, 1>;
type Pool<'d, ID, const MAX: usize> =
    service::Pool<'d, ID, tcp::Tcp, sync::Preserve, net::SocketAddr, 1, discover::Silent<MAX>>;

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

    fn plan<ID: Identity>(&self) -> Result<plan::Plan<ID, MAX>, PrepareError> {
        let mut spec = plan::Spec::new(self.base, self.max)
            .map_err(PrepareError::Retry)?
            .with_egress(self.egress);
        if let Some(life) = self.life {
            spec = spec.with_ttl(life);
        }
        plan::Plan::new(MAX, spec).map_err(PrepareError::Geometry)
    }

    pub fn prepare<ID: Identity, E>(
        self,
    ) -> Result<(settings::Config, plan::Plan<ID, MAX>, Catalog), PrepareError>
    where
        E: env::Spec<Transport = tcp::Tcp>,
    {
        let catalog = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(self.address, self.address),
        );
        let plan = self.plan()?;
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
    ) -> Result<Machine<'d, 'd, ID, N, Pool<'d, ID, MAX>, E>, creation::Error>
    where
        N: session::Parser<'d, 'd, E::Wire, ID, Codec: Codec<Staging = Buffered>>,
        E::Wire: wire::Spec + 'd,
        E: env::Spec<Transport = tcp::Tcp>,
        <E::Wire as wire::Spec>::Runtime<'d, 'd, ID>: Default,
    {
        let wire: <E::Wire as wire::Spec>::Runtime<'d, 'd, ID> = Default::default();
        let hash = random::HashState::new(driver, health::Domain::for_id(ID::ID.raw()));
        let (origin, leaf) = seed.split();
        plan.bind(Local::new(wire), hash, origin, leaf, domains)
            .prepare::<_, _, _, sync::Preserve, _, E, 1>(
                ingress::Plan::none(),
                failures::Root,
                app,
                catalog,
                driver,
            )
    }
}
