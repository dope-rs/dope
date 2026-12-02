use std::mem::ManuallyDrop;

use crate::network::wire;
use dope_core::driver::{
    self,
    route::{Epoch, Identity, indices},
};
use o3::base::time::Positive;

use crate::{
    app::{creation, env, receive::Owned},
    client::{
        self, app, attempt,
        conn::engine::{self, drive::cycle, liveness, shutdown::state},
        side,
        side::startup,
    },
    network::connection::{
        egress::{flight, reserve::demand},
        pool::{self, change},
    },
};

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> engine::Machine<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: side::mode::Mode<'d, ID>,
{
    pub fn prepare<R>(
        wire: R,
        ingress: engine::Storage<'w, 'd, ID, N, E::Wire>,
        failure: F,
        app: N,
        ctl: S,
        aux: X,
        caps: side::Capacities,
        egress: dope_net::link::egress::Config,
        ttl: Option<Positive>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error>
    where
        X: startup::Startup<'d, ID>,
        S::Discovery: Default,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let (aux, io, total) =
            aux.prepare::<<E::Transport as dope_net::Transport>::Prepared>(caps, driver)?;
        let main = caps.primary();
        let count = total.entries().get();
        let capacity = driver.driver_ref().outbound_cap().count().get();
        if count > capacity {
            return Err(creation::Error::Config(
                crate::ConfigError::ConnectorOutboundCapacity {
                    requested: count,
                    available: capacity,
                },
            ));
        }
        let edge = indices::Edge::from(total);
        let (retain, bytes) =
            <N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::prepare(
                &app, &ingress, main,
            )?;
        let requested = main.scale::<1>();
        let available = ctl.capacity();
        if requested > available {
            return Err(creation::Error::Attempt(attempt::ResizeError {
                requested,
                available,
            }));
        }
        let setup = demand::Fallible::prepare(egress, main);
        let base = change::raw::Storage::<
            ID,
            N::Send,
            (),
            { client::IOV_CAP },
            _,
            Option<flight::Lease<'d, { client::IOV_CAP }>>,
        >::try_new(setup, driver)?
        .prepare::<E::Wire, engine::Record<'w, 'd, ID, N, E::Wire>, Owned, _, wire::receive::publication::Receipt<E::Wire, N::Receipt>>(
            retain, bytes, wire, driver,
        )?;
        let timer = driver.driver_ref().timer();
        let stop = state::State::new();
        let handle = driver.driver_ref();
        let target = handle.targets::<ID>().bind(edge.slot(), Epoch::INITIAL);
        let ready = handle
            .ready()
            .make_slot(target.dispatch())
            .map_err(creation::Error::Ready)?;
        let drive = cycle::Cycle::new(timer, ready).map_err(creation::Error::Timer)?;
        let bound = pool::raw::Prepared::<
            ID,
            E::Transport,
            _,
            _,
            _,
            _,
            _,
            { client::IOV_CAP },
            _,
            _,
            _,
            _,
        >::try_reserve(base, total.into(), driver)?;
        let bound = bound.try_flights(driver.storage())?;
        let route = ctl.claim(&mut driver.storage())?;
        let pool::raw::Prepared {
            prepared,
            flights,
            reservation: outbound,
            addresses,
        } = bound;
        let pool = unsafe { prepared.commit(flights).bind(route) };
        let liveness = match liveness::State::try_new(main.into(), io, timer) {
            Ok(liveness) => liveness,
            Err(error) => {
                drop(pool);
                drop(outbound);
                drop(addresses);
                return Err(error);
            }
        };
        let side = aux.start(drive.target());
        Ok(Self {
            links: liveness::Links {
                pool: ManuallyDrop::new(pool),
                outbound,
                addresses,
                primary: main,
            },
            state: engine::State {
                liveness,
                app,
                failure,
                ingress,
                controller: ctl,
                side,
                shutdown: stop,
                connection_lifetime: ttl,
            },
            drive,
            discovery: Default::default(),
        })
    }
}
