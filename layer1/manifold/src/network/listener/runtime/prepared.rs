use std::marker;

use dope_core::driver::{
    self,
    route::{Identity, lease},
    schedule::ready::task::owner,
};
use dope_net::{Listen, Transport, link::egress::data};

use crate::{
    app::{creation, env, receive},
    network::{
        connection::{egress::exec, pool::change},
        listener::{
            self, IOV_CAP, config, conn, handler,
            runtime::{self, accept},
            writer::{self, memory},
        },
    },
};

pub struct Prepared<'w, 'd: 'w, ID: Identity, E, R, B, K, M>
where
    E: env::Spec,
    E::Transport: Listen,
    B: data::raw::Payload<'d> + 'd,
    K: Copy + 'd,
    M: exec::Mode,
{
    pub(super) config: config::Prepared<E::Transport>,
    pub(super) wire: R,
    pub(super) bound: Option<<E::Transport as Listen>::BoundListener>,
    pub(super) lifetime: Option<handler::Lifetime>,
    pub(super) application: Option<handler::Timing>,
    pub(super) accept: accept::Prepared<'d, ID>,
    pub(super) writes: memory::Arena<'d, ID, B, K>,
    pub(super) pool: change::raw::Storage<
        'd,
        ID,
        writer::Payload<B>,
        K,
        IOV_CAP,
        writer::Reserve<M>,
        conn::state::Control<'d, B, K>,
    >,
    pub(super) env: crate::Family<(E, ID)>,
    pub(super) owner: marker::PhantomData<fn(&'w ()) -> &'w ()>,
}

impl<'w, 'd: 'w, ID: Identity + 'd, E, R, B, K, M> Prepared<'w, 'd, ID, E, R, B, K, M>
where
    E: env::Spec,
    E::Transport: Listen,
    E::Wire: 'd,
    B: data::raw::Payload<'d> + 'd,
    K: Copy + 'd,
    M: exec::Mode,
    R: change::Prepare<'w, 'd, ID, E::Wire>,
{
    pub fn binding(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        let capacity = owner::Capacity::from(self.config.connections());
        driver::Binding::new(driver.timer(), capacity)
    }

    pub fn build<'watch, A>(
        self,
        app: A,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<listener::Listener<'watch, 'w, 'd, ID, A, E>, creation::Error>
    where
        A: handler::Application<
                'w,
                'd,
                ID,
                Wire = E::Wire,
                Egress = B,
                EgressTag = K,
                EgressMode = M,
            >,
    {
        use lease::Owner;

        let Self {
            config,
            wire,
            bound,
            lifetime,
            application: timing,
            accept,
            writes,
            pool,
            env,
            owner: _,
        } = self;
        let conns = config.connections();
        let (retain, bytes) =
            <A::Input as receive::Mode<A::Wire>>::capacity(A::retention(&app), conns)
                .map_err(creation::Error::Config)?;
        let recv = <A::Input as receive::Resources>::provision(bytes, driver)?;
        let pool = pool.prepare::<E::Wire, conn::State<'d, ID, A::Conn>, A::Input, R, ()>(
            retain, bytes, wire, driver,
        )?;
        let base = lifetime.unwrap_or_else(handler::Lifetime::persistent);
        let times = timing.unwrap_or_default().combine(A::timing(&app));
        let sched = runtime::Schedule::new();
        let mut route = Owner::try_reserve(driver).map_err(creation::Error::Route)?;
        let bound = match bound {
            Some(source) => <E::Transport as Listen>::adopt(route.driver(), source),
            None => <E::Transport as Listen>::bind(
                route.driver(),
                &config.bind,
                config.backlog,
                &config.transport,
            ),
        };
        let (fd, addr) = bound.map_err(creation::Error::Binding)?;
        let opts = <E::Transport as Transport>::options(config.stream);
        let (accept, acc_req) = accept
            .bind(fd, opts, watch)
            .map_err(creation::Error::Allocation)?;
        let (pool, pool_req) = pool;
        let flights = route
            .driver()
            .storage()
            .try_flights(pool_req.pair(acc_req))
            .map_err(creation::Error::Allocation)?;
        let (pool_ops, acc_ops) = flights.slots();
        let pool = pool.commit(pool_ops);
        let accept = accept.commit(acc_ops);
        let route = route.into_claim();
        // SAFETY: this route owns the committed native reservations. The listener
        // owns the pool through terminal completion before releasing its storage.
        let pool = unsafe { pool.bind(route) };
        Ok(listener::Listener {
            owner: writer::Owner::try_new::<E::Timing>(pool, writes, base, times)
                .map_err(creation::Error::Heap)?,
            accept,
            bound_addr: addr,
            app,
            receive_authority: recv,
            schedule: sched,
            env,
        })
    }
}
