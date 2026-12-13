use crate::network::listener::sealed::{Arena, Backing};
use dope_core::driver::{
    self,
    route::{Identity, lease},
    schedule::ready::node::owner,
};
use dope_net::{Listen, link::egress::data};
use o3::base::cell::region;

use crate::{
    app::{
        creation,
        env::{self, quota},
        receive,
    },
    network::{
        conn::{egress::exec, pool::change},
        listener::{
            self, handler, native,
            runtime::{self, accept},
        },
    },
};

use crate::network::listener::topology::{Bundle, install::Binding};

pub struct Prepared<'w, 'd: 'w, ID: Identity, E, R, B, K, M>
where
    E: env::Spec,
    E::Transport: Listen<Prepared: quota::Family>,
    B: data::Payload<'d> + 'd,
    K: Copy + 'd,
    M: exec::Mode,
{
    pub(super) install: Binding<'w, ID, E, R>,
    pub(super) payer: region::Seed<'d, ID::Path, ((),)>,
    pub(super) route: lease::Claim<'d, ID>,
    pub(super) accept:
        accept::Prepared<'d, ID, E::Native, <listener::Socket<E> as quota::Family>::Quota<'d, ID>>,
    pub(super) writes: Backing<'d, ID, B, K>,
    pub(super) pool: super::Storage<'d, ID, B, K, M>,
}

impl<'w, 'd, ID: Identity + 'd, E, R, B, K, M> Prepared<'w, 'd, ID, E, R, B, K, M>
where
    E: env::Spec,
    E::Transport: Listen<Prepared: quota::Family>,
    E::Wire: 'd,
    B: data::Payload<'d> + 'd,
    K: Copy + 'd,
    M: exec::Mode,
    R: change::Prepare<'w, 'd, ID, E::Wire>,
{
    pub fn binding(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        let capacity = owner::Capacity::from(self.install.connections);
        driver::Binding::new(driver.timer(), capacity)
    }

    pub fn build<'watch, A>(
        self,
        app: A,
        watch: &'watch listener::Watch<'d>,
        driver: &mut driver::Local<'d>,
        domains: &'d mut <A::Input as receive::Resources>::Domains,
    ) -> Result<listener::Listener<'watch, 'w, 'd, Bundle<ID, A, E>>, creation::Error>
    where
        E::Native: native::Listen<E::Transport>,
        A: handler::Application<
                'w,
                'd,
                ID,
                Wire = E::Wire,
                Native = E::Native,
                Egress = B,
                EgressTag = K,
                EgressMode = M,
            >,
        A::Peer: handler::For<listener::Socket<E>>,
    {
        let Self {
            install:
                Binding {
                    source,
                    connections: conns,
                    wire,
                    stream,
                    lifetime,
                    application: timing,
                    ..
                },
            payer,
            route,
            accept,
            writes,
            pool,
        } = self;
        let (retain, bytes) =
            <A::Input as receive::Mode<A::Wire>>::capacity(A::retention(&app), conns)
                .map_err(creation::Error::Config)?;
        let recv = <A::Input as receive::Resources>::provision(bytes, payer, domains)?;
        let pool = pool.prepare::<E::Wire, listener::Record<'w,'d,A,ID>, A::Input, R, (), <E::Native as native::Policy>::Connection<'d>, _>(
            retain, bytes, wire, driver, writes.columns,
        )?;
        let base = lifetime.unwrap_or_else(handler::Lifetime::persistent);
        let times = timing.unwrap_or_default().combine(A::TIMING);
        let sched = runtime::Schedule::new();
        let (fd, addr) = <E::Native as native::Listen<E::Transport>>::bind::<ID>(
            driver,
            source,
            stream,
            accept.permit,
        )?;
        let (accept, acc_req) = accept
            .bind::<listener::Socket<E>, A::Peer>(fd, watch, driver.driver_ref())
            .map_err(creation::Error::Allocation)?;
        let (pool, pool_req) = pool;
        let flights = driver
            .storage()
            .try_flights(pool_req.pair(acc_req))
            .map_err(creation::Error::Allocation)?;
        let (pool_ops, acc_ops) = flights.slots();
        let accept = accept.commit(acc_ops);
        // SAFETY: this route owns the committed native reservations. The listener
        // owns the pool through terminal completion before releasing its storage.
        let (pool, columns) = pool.bind(route, pool_ops);
        let writes = Arena::bind(writes.direct, writes.headers, columns, driver.driver_ref());
        Ok(listener::Listener {
            owner: listener::Owner::try_new::<E::Timing>(pool, writes, base, times)
                .map_err(creation::Error::Heap)?,
            accept,
            bound_addr: addr,
            app,
            receive_authority: recv,
            schedule: sched,
        })
    }
}
