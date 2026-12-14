use crate::{
    Pooled,
    app::{creation, env},
    client::{
        self,
        app::{Application, resume},
        attempt::{self, queue::mailbox::Domain},
        conn::engine::{
            Bundle, Control, Drive, Found, Input, Peers, Receipt, Record, Spec, State, Storage,
            liveness::{self, Links},
            shutdown::state,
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
    service::{self, discover, sync},
};
use dope_core::{
    control,
    driver::{
        self,
        route::{Identity, indices, lease},
        schedule::clock,
    },
    executor,
    topology::lending,
};
use dope_net::{Transport, link::egress::Config};
use o3::base::{num::Epoch, time::Positive};
use std::{iter, marker::PhantomData, pin};

mod app;
mod cycle;

trait Passive {}

impl<T: Transport, C, O, ID: Identity> Passive for &Domain<'_, T, C, O, ID> {}

impl<ID: Identity, T: Transport, R: sync::Policy, I: Eq, const N: usize, const MAX: usize> Passive
    for service::Pool<'_, ID, T, R, I, N, discover::Silent<MAX>>
{
}

#[pin_project::pin_project(!Unpin)]
pub struct Machine<'w, 'd: 'w, P: Spec<'w, 'd>> {
    pub(super) peers: Peers<'w, 'd, P>,
    #[pin]
    pub(super) drive: Drive<'d, P::Id>,
    discovery: Found<'w, 'd, P>,
}

impl<'w, 'd, ID: Identity + 'd, N, S, E, X, F> Machine<'w, 'd, Bundle<ID, N, S, E, X, F>>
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
        route: lease::Claim<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error>
    where
        X: Startup<'d, ID>,
        S::Discovery: Default,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let (aux, io, caps) =
            aux.prepare::<<E::Transport as dope_net::Transport>::Prepared>(caps, driver)?;
        let main = caps.primary();
        let total = caps.total();
        let count = total.entries().get();
        let handle = driver.driver_ref();
        let capacity = handle.outbound_cap().get();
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
        let (base, flights) = change::Storage::<
            ID,
            N::Send,
            (),
            { client::IOV_CAP },
            _,
            Option<Lease<'d, ID, { client::IOV_CAP }>>,
        >::try_new(setup, driver, iter::empty())?
        .prepare::<E::Wire, Record<'w, 'd, ID, N, E::Wire>, Input, _, Receipt<'w, 'd, ID, N, E::Wire>, _, _>(
            retain, bytes, wire, driver, (),
        )?;
        let timer = handle.timer();
        let space = handle.targets::<ID>();
        let target = space.bind(edge.slot(), Epoch::INITIAL);
        let ready = handle
            .ready()
            .make_slot(target.dispatch())
            .map_err(creation::Error::Ready)?;
        let drive = Drive::new(timer, ready).map_err(creation::Error::Timer)?;
        let links = Links::try_new(base, flights, route, caps, driver)?;
        let liveness = liveness::State::try_new(main.into(), space, io, timer)?;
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
                    ttl,
                },
            },
            drive,
            discovery: Default::default(),
        })
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>> Machine<'w, 'd, P> {
    pub fn session(&self) -> &P::App {
        &self.peers.state.app
    }

    pub fn control(self: pin::Pin<&mut Self>) -> Control<'_, 'w, 'd, P> {
        Control(self.project().peers)
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>> control::Project<'d> for Machine<'w, 'd, P>
where
    Self: executor::raw::App<'d, Access = Self>,
{
    type View<'step>
        = Control<'step, 'w, 'd, P>
    where
        Self: 'step,
        'd: 'step;

    fn project<'step>(owner: control::Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        owner.exclusive().control()
    }
}

impl<'w, 'd, ID: Identity + 'd, N, R, I, E, const ENDPOINTS: usize, H>
    Machine<
        'w,
        'd,
        Bundle<
            ID,
            N,
            service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS>,
            E,
            side::Disabled,
            H,
        >,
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
                    ttl: state.ttl,
                },
            },
            drive: self.drive,
            discovery: discover::Refreshing::new(lookup, watch, at),
        }
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>> executor::raw::Layout<'d> for Machine<'w, 'd, P> {
    type Scope = PhantomData<P::Id>;
    type ParkPlan = ();
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>> lending::Resume<'d> for Machine<'w, 'd, P> where
    Self: executor::raw::App<'d>
{
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>> lending::Root<'d> for Machine<'w, 'd, P>
where
    P::App: lending::Root<'d> + Unpin,
{
    type Provider = <P::App as lending::Root<'d>>::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(pin::Pin::new(&self.get_ref().peers.state.app))
    }
}
