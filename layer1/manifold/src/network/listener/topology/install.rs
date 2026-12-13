use crate::network::listener::sealed::Backing;
use std::marker;

use dope_core::driver::{
    self,
    route::{Identity, lease, table::conn::Capacity},
};
use dope_net::{
    Transport,
    link::egress::{self, data},
};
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
            self, config, handler,
            native::{self, Source},
            runtime::accept,
            writer::memory::geometry::Geometry,
        },
    },
};

use crate::network::listener::topology::Prepared;

pub struct Install<'w, ID: Identity, E, R>
where
    E: env::Spec,
    E::Transport: dope_net::Listen<Prepared: quota::Family>,
{
    binding: Binding<'w, ID, E, R>,
    direct: config::Flights,
    egress: egress::Config,
    per_ip: <listener::Socket<E> as quota::Family>::PerIp,
}

pub(super) struct Binding<'w, ID, E: env::Spec, R>
where
    E::Transport: dope_net::Listen,
{
    pub(super) source: Source<E::Transport>,
    pub(super) connections: Capacity,
    pub(super) stream: <E::Transport as Transport>::StreamConfig,
    pub(super) wire: R,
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
        Self::select(config, wire, None)
    }

    pub fn select(
        config: config::Prepared<E::Transport>,
        wire: R,
        bound: Option<<E::Transport as dope_net::Listen>::BoundListener>,
    ) -> Self {
        let source = match bound {
            Some(bound) => Source::Adopt(bound),
            None => Source::Bind(config.bind, config.backlog, config.transport),
        };
        Self::from_source(
            source,
            config.connections,
            config.stream,
            config.direct_flights,
            config.egress,
            wire,
            config.per_ip,
        )
    }

    pub fn adopt(
        bound: <E::Transport as dope_net::Listen>::BoundListener,
        cap: Capacity,
        stream: <E::Transport as Transport>::StreamConfig,
        direct: config::Flights,
        egress: egress::Config,
        wire: R,
    ) -> Self {
        Self::from_source(
            Source::Adopt(bound),
            cap,
            stream,
            direct,
            egress,
            wire,
            Default::default(),
        )
    }

    fn from_source(
        source: Source<E::Transport>,
        cap: Capacity,
        stream: <E::Transport as Transport>::StreamConfig,
        direct: config::Flights,
        egress: egress::Config,
        wire: R,
        per_ip: <listener::Socket<E> as quota::Family>::PerIp,
    ) -> Self {
        Self {
            binding: Binding {
                source,
                connections: cap,
                stream,
                wire,
                lifetime: None,
                application: None,
                env: marker::PhantomData,
                owner: marker::PhantomData,
            },
            direct,
            egress,
            per_ip,
        }
    }

    /// Replaces the env default with one fully validated listener
    /// lifetime policy. The value is consumed before admission is enabled.
    pub fn with_life(mut self, life: handler::Lifetime) -> Self {
        self.binding.lifetime = Some(life);
        self
    }

    /// Installs an independent application deadline root without granting
    /// authority over connection retirement.
    pub fn with_timing(mut self, timing: handler::Timing) -> Self {
        self.binding.application = Some(timing);
        self
    }

    pub fn prepare<'d: 'w, B, K, M>(
        self,
        hash: random::HashState<'d>,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
    ) -> Result<Prepared<'w, 'd, ID, E, R, B, K, M>, creation::Error>
    where
        ID: 'd,
        B: data::Payload<'d> + 'd,
        K: Copy + 'd,
        M: exec::Mode,
        E::Wire: 'd,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let conns = self.binding.connections;
        let shape = Geometry::<M>::resolve(self.egress, self.direct, conns)
            .map_err(creation::Error::Config)?;
        let (payer, lane) = seed.split();
        let (route, lane) = lease::Claim::new(lane);
        let (lane, home) = lane.split();
        let accept = accept::Prepared::<ID, E::Native, _>::try_new::<
            listener::Socket<E>,
            E::Admission,
        >(conns, self.per_ip, hash, driver.driver_ref(), lane.token())?;
        let (writes, setup, controls) = Backing::try_new::<
            M,
            <E::Native as native::Policy>::Connection<'d>,
        >(shape, conns.into(), driver, home)
        .map_err(creation::Error::Allocation)?;
        let pool = super::Storage::<ID, B, K, M>::try_new(setup, driver, controls)?;
        Ok(Prepared {
            payer,
            route,
            install: self.binding,
            accept,
            writes,
            pool,
        })
    }
}
