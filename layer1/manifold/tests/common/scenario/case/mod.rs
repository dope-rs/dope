use std::{net, time};

use dope_core::driver::{self, route::Identity, settings::errors};
use dope_manifold::{
    app::{Host, creation, env},
    client::session,
    network::client::{self, topology::plan},
    service::{self, health, sync},
};
use dope_manifold::network::connection::egress;
use dope_net::tcp;
use dope_manifold::network::wire;
use dope_manifold::network::wire::domain;
use dope_runtime::{executor::session::Error, random};
use o3::base::time::Positive;

use crate::common::scenario;

pub mod attempt;
pub mod listener;
mod value;

pub use value::{PendingSession, Value};

#[derive(Debug)]
pub enum Failure<'report, R> {
    Install(creation::Error),
    Application(Error<'report, R>),
}

pub(crate) fn checked<R>(result: Result<R, dope_test::scope::Error<'_, R>>) -> R {
    result
        .as_ref()
        .map_err(dope_test::scope::Error::cause)
        .expect("native lifecycle");
    result.ok().expect("native lifecycle")
}

#[derive(Debug)]
pub enum PrepareError {
    Geometry(errors::Claim),
    Config(errors::Claim),
    Retry(health::Error),
}

pub struct Connector<const MAX: usize> {
    address: net::SocketAddr,
    base: time::Duration,
    max: time::Duration,
    egress: dope_net::link::egress::Config,
    life: Option<Positive>,
}

impl<const MAX: usize> Connector<MAX> {
    pub const fn new(address: net::SocketAddr, base: time::Duration, max: time::Duration) -> Self {
        Self {
            address,
            base,
            max,
            egress: dope_net::link::egress::Config::DEFAULT,
            life: None,
        }
    }

    pub const fn egress(mut self, config: dope_net::link::egress::Config) -> Self {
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
    ) -> Result<
        (
            scenario::Runtime,
            plan::Plan<ID, MAX>,
            service::Snapshot<service::Endpoint<net::SocketAddr, net::SocketAddr>, 1>,
        ),
        PrepareError,
    >
    where
        E: env::Spec<Transport = tcp::Tcp>,
    {
        let catalog = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(self.address, self.address),
        );
        let plan = self.plan()?;
        let runtime =
            scenario::Runtime::try_for_plan::<E::Driver, _>(&plan).map_err(PrepareError::Config)?;
        Ok((runtime, plan, catalog))
    }

    pub fn build<'d, ID: Identity + 'd, N, E>(
        plan: plan::Plan<ID, MAX>,
        catalog: service::Snapshot<service::Endpoint<net::SocketAddr, net::SocketAddr>, 1>,
        app: N,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<
        Host<client::Pool<'d, 'd, ID, MAX, N, sync::Preserve, net::SocketAddr, E, 1>>,
        creation::Error,
    >
    where
        N: session::Target<'d, ID, MAX> + plan::Staged<'d, ID, session::codec::staging::Buffered>,
        E: env::Spec<Transport = tcp::Tcp>,
        E::Wire: 'd,
        <E::Wire as wire::Spec>::Runtime<'d, 'd, ID>: Default,
    {
        let setup = session::Setup::new(app, session::ingress::Plan::none());
        let wire: <E::Wire as wire::Spec>::Runtime<'d, 'd, ID> = Default::default();
        let hash = random::HashState::new(driver, health::Domain::for_id(ID::ID.raw()));
        let native = plan
            .bind(domain::Local::new(wire), hash)
            .prepare::<_, _, sync::Preserve, _, E, 1>(setup, catalog, driver)?;
        Ok(Host::new(native))
    }
}
