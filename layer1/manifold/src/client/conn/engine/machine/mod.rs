use crate::{
    Pooled,
    app::{creation, env, receive::Owned},
    client::{
        self,
        app::{Application, resume},
        attempt,
        conn::{
            Id,
            engine::{
                Drive, Peers, Receipt, Record, State, Storage,
                liveness::{self, Links},
                shutdown::state,
            },
        },
        session,
        side::{self, mode::Mode, startup::Startup},
    },
    network::{
        conn::{
            egress::{reserve::demand, storage::Lease},
            pool::change,
        },
        wire,
    },
    service::{self, bindings::failures, discover, sync},
};
use dope_core::{
    driver::{
        self,
        route::{Identity, indices},
        schedule::clock,
    },
    executor,
    topology::lending,
};
use dope_net::link::egress::Config;
use o3::base::{num::Epoch, time::Positive};
use std::{marker::PhantomData, pin};

mod app;

#[pin_project::pin_project(!Unpin)]
pub struct Machine<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X = side::Disabled, F = failures::Root>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub(crate) peers: Peers<'w, 'd, ID, N, S, E, X, F>,
    #[pin]
    pub(crate) drive: Drive<'d, ID>,
    pub(crate) discovery: S::Discovery,
}

impl<'w, 'd, ID: Identity + 'd, N, S, E, X, F> Machine<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub fn prepare<R>(
        wire: R,
        (ingress, failure, app): (Storage<'w, 'd, ID, N, E::Wire>, F, N),
        ctl: S,
        aux: X,
        (caps, egress, ttl): (side::Capacities, Config, Option<Positive>),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error>
    where
        X: Startup<'d, ID>,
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
        let (retain, bytes) = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::prepare(
            &app, &ingress, main,
        )?;
        let wanted = main.scale::<1>();
        let have = ctl.capacity();
        if wanted > have {
            return Err(creation::Error::Attempt(attempt::ResizeError {
                requested: wanted,
                available: have,
            }));
        }
        let setup = demand::Fallible::prepare(egress, main);
        let (base, flights) = change::raw::Storage::<
            ID,
            N::Send,
            (),
            { client::IOV_CAP },
            _,
            Option<Lease<'d, { client::IOV_CAP }>>,
        >::try_new(setup, driver)?
        .prepare::<E::Wire, Record<'w, 'd, ID, N, E::Wire>, Owned, _, Receipt<'w, 'd, ID, N, E::Wire>, _>(
            retain, bytes, wire, driver,
        )?;
        let timer = driver.driver_ref().timer();

        let handle = driver.driver_ref();
        let target = handle.targets::<ID>().bind(edge.slot(), Epoch::INITIAL);
        let ready = handle
            .ready()
            .make_slot(target.dispatch())
            .map_err(creation::Error::Ready)?;
        let drive = Drive::new(timer, ready).map_err(creation::Error::Timer)?;
        let bound = base.try_outbound(flights, total.into(), driver)?;
        let route = ctl.claim(&mut driver.storage())?;
        let links = Links::bind(bound, route, main);
        let liveness = liveness::State::try_new(main.into(), io, timer)?;
        let side = aux.start(drive.target());
        Ok(Self {
            peers: Peers {
                links,
                state: State {
                    liveness,
                    app,
                    failure,
                    ingress,
                    controller: ctl,
                    side,
                    shutdown: state::State::new(),
                    connection_lifetime: ttl,
                },
            },
            drive,
            discovery: Default::default(),
        })
    }

    pub fn session(&self) -> &N {
        &self.peers.state.app
    }

    pub fn session_mut(self: pin::Pin<&mut Self>) -> &mut N {
        &mut self.project().peers.state.app
    }

    pub fn conn_mut(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Option<&mut N::ConnState> {
        let links = &mut self.project().peers.links;
        let slot = links.pool.slab.access().get(conn.key().parts())?;
        Some(&mut slot.state.phase.as_mut()?.conn.conn_state)
    }

    pub fn try_wake(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Result<(), Id<'d, ID>> {
        let this = self.project();
        let Some(slot) = this.peers.links.pool.slab.get(conn.key().parts()) else {
            return Err(conn);
        };
        slot.io().wake_target().wake();
        Ok(())
    }
}

impl<'w, 'd, ID: Identity + 'd, N, R, I, E, const ENDPOINTS: usize, H>
    Machine<
        'w,
        'd,
        ID,
        N,
        service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS>,
        E,
        side::Disabled,
        H,
    >
where
    N: session::Parser<'w, 'd, E::Wire, ID>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    I: Eq,
    R: sync::Policy,
{
    pub fn discover<D: discover::Output + discover::RefreshAt<'d>, O>(
        self,
        lookup: D,
        watch: O,
        at: clock::Moment<'d>,
    ) -> Pooled<'w, 'd, ID, N, E, R, I, ENDPOINTS, discover::Refreshing<'d, D, O>, side::Disabled, H>
    {
        let Peers { links, state } = self.peers;
        Machine {
            peers: Peers {
                links,
                state: State {
                    liveness: state.liveness,
                    app: state.app,
                    failure: state.failure,
                    ingress: state.ingress,
                    controller: state.controller.bind(),
                    side: state.side,
                    shutdown: state.shutdown,
                    connection_lifetime: state.connection_lifetime,
                },
            },
            drive: self.drive,
            discovery: discover::Refreshing::new(lookup, watch, at),
        }
    }
}

impl<'w, 'd, ID, N, S, E, X, F> executor::raw::Layout<'d> for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: stopped quiescence leaves neither primary nor side operations awaiting dispatch.
unsafe impl<'w, 'd, ID, N, S, E, X, F> lending::raw::Resume<'d>
    for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
    Self: executor::raw::App<'d>,
{
}

impl<'w, 'd, ID, N, S, E, X, F> lending::Root<'d> for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: Application<'w, 'd, E::Wire, ID> + lending::Root<'d> + Unpin,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Provider = N::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(pin::Pin::new(&self.get_ref().peers.state.app))
    }
}
