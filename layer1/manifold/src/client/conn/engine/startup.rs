use dope_core::driver::{
    self,
    route::{Epoch, Identity, indices},
};
use crate::network::connection::pool;
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::pool::change;
use o3::base::time::Positive;

use crate::{
    app::{creation, env},
    client::{
        self, app, attempt, conn,
        conn::engine::{self, drive::cycle, liveness, retain, shutdown::state},
        side, side::startup,
    },
};

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X>
    engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Receive<'d, ID>,
    (A::Input, A::Continuation): retain::Policy<'w, 'd, ID, A>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: side::mode::Mode<'d, ID>,
{
    pub(crate) fn prepare<R>(
        wire: R,
        app: A,
        ctl: S,
        aux: X,
        caps: side::Capacities,
        egress: dope_net::link::egress::Config,
        ttl: Option<Positive>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, creation::Error>
    where
        X: startup::Startup<'d, ID>,
        R: change::Prepare<'w, 'd, ID, A::Wire>,
    {
        let (aux, io, total) = aux
            .prepare::<<E::Transport as dope_net::Transport>::Prepared>(caps, driver)?;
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
            <(A::Input, A::Continuation) as retain::Policy<'w, 'd, ID, A>>::prepare(&app, main)?;
        let requested = main.scale::<1>();
        let available = ctl.capacity();
        if requested > available {
            return Err(creation::Error::Attempt(attempt::ResizeError {
                requested,
                available,
            }));
        }
        let setup = demand::Fallible::prepare(egress, main);
        let base = change::raw::Storage::<ID, A::Send, (), { client::IOV_CAP }, _>
            ::try_new(setup, driver)?
            .prepare::<
                A::Wire,
                conn::State<'d, A::Conn, side::Primary<'d, ID>>,
                A::Input,
                _,
            >(retain, bytes, wire, driver)?;
        let timer = driver.driver_ref().timer();
        let stop = state::State::new();
        let handle = driver.driver_ref();
        let target = handle.targets::<ID>().bind(edge.slot(), Epoch::INITIAL);
        let ready = handle.ready().make_slot(target.dispatch())
            .map_err(creation::Error::Ready)?;
        let drive = cycle::Cycle::new(timer, ready).map_err(creation::Error::Timer)?;
        let bound = pool::raw::Prepared::try_reserve(base, total.into(), driver)?;
        let bound = bound.try_flights(driver.storage.reborrow())?;
        let route = ctl.claim(&mut driver.storage)?;
        let links = liveness::Links::try_new(bound, route, main, io, timer)?;
        let side = aux.start(drive.target());
        Ok(Self {
            links,
            app,
            controller: ctl,
            side,
            shutdown: stop,
            connection_lifetime: ttl,
            drive,
        })
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd, A, T: dope_net::Transport, E>
    engine::Machine<'w, 'd, ID, A, attempt::queue::Control<'source, 'd, T, ID>, E>
where
    A: app::Receive<'d, ID>,
    (A::Input, A::Continuation): retain::Policy<'w, 'd, ID, A>,
    E: env::Spec<Wire = A::Wire, Transport = T>,
{
    pub fn try_new<R>(
        app: A,
        source: &'source attempt::queue::Source<'d, T, ID>,
        cap: dope_core::driver::route::table::conn::Capacity,
        egress: dope_net::link::egress::Config,
        wire: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, creation::Error>
    where
        R: change::Prepare<'w, 'd, ID, A::Wire>,
    {
        Self::prepare(
            wire, app, attempt::queue::Control { source }, side::Disabled,
            side::Capacities::standard(cap), egress, None, driver,
        )
    }
}
