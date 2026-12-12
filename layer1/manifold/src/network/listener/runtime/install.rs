use std::marker;

use dope_core::driver::{
    self,
    route::{Identity, lease},
};
use dope_net::link::egress::data;
use dope_runtime::random;
use o3::base::cell::region;

use crate::{
    app::{
        creation,
        env::{self, quota},
    },
    network::{
        conn::{egress::exec, pool::change},
        listener::{
            self, IOV_CAP, config, conn, handler, runtime::accept,
            writer::memory::geometry::Geometry,
        },
    },
};

pub struct Install<'w, ID: Identity, E, R>
where
    E: env::Spec,
    E::Transport: dope_net::Listen<Prepared: quota::Family>,
{
    pub(super) config: config::Prepared<E::Transport>,
    pub(super) wire: R,
    pub(super) bound: Option<<E::Transport as dope_net::Listen>::BoundListener>,
    pub(super) lifetime: Option<handler::Lifetime>,
    pub(super) application: Option<handler::Timing>,
    env: crate::Family<(E, ID)>,
    /// Retains the exact wire-owner lifetime independently of driver generation.
    owner: marker::PhantomData<fn(&'w ()) -> &'w ()>,
}

impl<'w, ID: Identity, E, R> Install<'w, ID, E, R>
where
    E: env::Spec,
    E::Transport: dope_net::Listen<Prepared: quota::Family>,
{
    pub fn new(config: config::Prepared<E::Transport>, wire: R) -> Self {
        Self {
            config,
            wire,
            bound: None,
            lifetime: None,
            application: None,
            env: marker::PhantomData,
            owner: marker::PhantomData,
        }
    }

    pub fn with_bound(
        mut self,
        bound: Option<<E::Transport as dope_net::Listen>::BoundListener>,
    ) -> Self {
        self.bound = bound;
        self
    }

    /// Replaces the env default with one fully validated listener
    /// lifetime policy. The value is consumed before admission is enabled.
    pub fn with_life(mut self, life: handler::Lifetime) -> Self {
        self.lifetime = Some(life);
        self
    }

    /// Installs an independent application deadline root without granting
    /// authority over connection retirement.
    pub fn with_timing(mut self, timing: handler::Timing) -> Self {
        self.application = Some(timing);
        self
    }

    pub fn prepare<'d: 'w, B, K, M>(
        self,
        hash: random::HashState<'d>,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
    ) -> Result<listener::Prepared<'w, 'd, ID, E, R, B, K, M>, creation::Error>
    where
        ID: 'd,
        B: data::raw::Payload<'d> + 'd,
        K: Copy + 'd,
        M: exec::Mode,
        E::Wire: 'd,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let plan = &self.config;
        let conns = plan.connections();
        let shape = Geometry::<M>::resolve(plan.egress, plan.direct_flights, conns)
            .map_err(creation::Error::Config)?;
        let (payer, lane) = seed.split();
        let (route, lane) = lease::Claim::new(lane);
        let accept = accept::Prepared::<ID, E::Native, _>::try_new::<
            listener::Socket<E>,
            E::Admission,
        >(conns, plan.per_ip, hash, driver.driver_ref(), lane.token())?;
        let (writes, setup) =
            listener::raw::Arena::try_new(shape, conns.into(), driver.driver_ref())
                .map_err(creation::Error::Allocation)?;
        let pool = change::raw::Storage::<ID, _, K, IOV_CAP, _, conn::Control<'d, B, K>>::try_new(
            setup, driver,
        )?;
        Ok(listener::Prepared {
            payer,
            route,
            install: self,
            accept,
            writes,
            pool,
        })
    }
}
