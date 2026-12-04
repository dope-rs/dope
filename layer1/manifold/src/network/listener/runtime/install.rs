use std::marker;

use dope_core::driver::{self, route::Identity, schedule::ready::task::owner};
use dope_net::link::egress::data;
use dope_runtime::random;

use crate::{
    app::{
        creation,
        env::{self, quota},
    },
    network::{
        conn::{egress::exec, pool::change},
        listener::{
            self, IOV_CAP, config, conn, handler,
            runtime::accept,
            writer::memory::{self, geometry::Geometry},
        },
    },
};

pub struct Install<'w, ID: Identity, E, R>
where
    E: env::Spec,
    E::Transport: dope_net::Listen,
{
    config: config::Prepared<E::Transport>,
    wire: R,
    bound: Option<<E::Transport as dope_net::Listen>::BoundListener>,
    lifetime: Option<handler::Lifetime>,
    application: Option<handler::Timing>,
    env: crate::Family<(E, ID)>,
    /// Retains the exact wire-owner lifetime independently of driver generation.
    owner: marker::PhantomData<fn(&'w ()) -> &'w ()>,
}

impl<'w, ID: Identity, E, R> Install<'w, ID, E, R>
where
    E: env::Spec,
    E::Transport: dope_net::Listen,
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

    /// Binds application construction to this listener's capacity and driver clock.
    pub fn binding<'d: 'w>(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        let capacity = owner::Capacity::from(self.config.connections());
        driver::Binding::new(driver.timer(), capacity)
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
    ) -> Result<listener::Prepared<'w, 'd, ID, E, R, B, K, M>, creation::Error>
    where
        ID: 'd,
        B: data::raw::Payload<'d> + 'd,
        K: Copy + 'd,
        M: exec::Mode,
        E::Wire: 'd,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let Self {
            config: plan,
            wire,
            bound,
            lifetime,
            application: timing,
            env: _,
            owner,
        } = self;
        let conns = plan.connections();
        let count = conns.entries().get();
        let shape = Geometry::<M>::resolve(plan.egress, plan.direct_flights, conns)
            .map_err(creation::Error::Config)?;
        let maximum = driver.driver_ref().accept_cap().count().get();
        if count > maximum {
            return Err(creation::Error::Config(
                crate::ConfigError::ListenerAcceptCapacity {
                    actual: count,
                    maximum,
                },
            ));
        }
        let limit = plan
            .per_ip
            .unwrap_or(<E::Admission as quota::Policy>::PER_IP);
        let accept = accept::Prepared::<ID>::try_new(conns, limit, hash)?;
        let (writes, setup) =
            memory::Arena::<ID, B, K>::try_new(shape, conns.into(), driver.driver_ref())
                .map_err(creation::Error::Allocation)?;
        let pool = change::raw::Storage::<ID, _, K, IOV_CAP, _, conn::Control<'d, B, K>>::try_new(
            setup, driver,
        )?;
        Ok(listener::Prepared {
            config: plan,
            wire,
            bound,
            lifetime,
            application: timing,
            accept,
            writes,
            pool,
            owner,
        })
    }
}
