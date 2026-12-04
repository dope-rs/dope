use crate::client::conn::engine::{
    Drive, Peers, RecvStore, State, Storage,
    ops::{close, fail, opens},
    shutdown::{self, state},
    transfer::{self, send},
};
use crate::{
    app::{Maintain, Park, creation, env},
    client::{
        app::{self, Stop as _},
        attempt,
        conn::Id,
        session,
        side::{self, complete::Complete, mode::Mode, startup::Startup},
    },
    network::{
        client::cycle::Cycle,
        conn::pool::{change, recv::delivery},
        wire::{self, open::Runtime, receive::Policy},
    },
    service::{
        self,
        bindings::failures::{self, end},
        discover, sync,
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self,
        life::{self, finish::Finish},
        route::{self, Identity, kind::Any, table},
        schedule::{self, clock},
        settings,
    },
    executor,
    io::event::{Dispatch, Selected},
    topology::lending,
};
use dope_net::link::egress::Config;
use o3::base::time::Positive;
use std::{marker::PhantomData, ops::ControlFlow, pin};

mod startup;

#[pin_project::pin_project(!Unpin)]
pub struct Machine<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X = side::Disabled, F = failures::Root>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub(crate) peers: Peers<'w, 'd, ID, N, S, E, X, F>,
    #[pin]
    pub(crate) drive: Drive<'d, ID>,
    pub(crate) discovery: S::Discovery,
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> Machine<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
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

    pub fn prepare<R>(
        wire: R,
        ingress: Storage<'w, 'd, ID, N, E::Wire>,
        failure: F,
        app: N,
        ctl: S,
        aux: X,
        caps: side::Capacities,
        egress: Config,
        ttl: Option<Positive>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error>
    where
        X: Startup<'d, ID>,
        S::Discovery: Default,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let (aux, io, total) =
            aux.prepare::<<E::Transport as dope_net::Transport>::Prepared>(caps, driver)?;
        let (links, liveness, drive) = startup::reserve::<ID, N, S, E, X, R>(
            wire,
            &app,
            &ingress,
            &ctl,
            io,
            caps.primary(),
            total,
            egress,
            driver,
        )?;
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
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, E, const ENDPOINTS: usize, H>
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
    ) -> Machine<
        'w,
        'd,
        ID,
        N,
        service::Pool<
            'd,
            ID,
            <E as env::Spec>::Transport,
            R,
            I,
            ENDPOINTS,
            discover::Refreshing<'d, D, O>,
        >,
        E,
        side::Disabled,
        H,
    > {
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

impl<'w, 'd: 'w, ID, N, S, E, X, F> executor::raw::Layout<'d> for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: the engine retains each admitted primary and side operation through final completion.
unsafe impl<'w, 'd: 'w, ID, N, S, E, X, F> executor::raw::App<'d>
    for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
    X: Complete<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, RecvStore<E::Wire>>,
    Self: Cycle<'d> + shutdown::Drain<'d>,
    Peers<'w, 'd, ID, N, S, E, X, F>: opens::Phase<'d, ID>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn install(app: pin::Pin<&mut Self>, _: life::Install<'_, 'd>) {
        if S::WAKE_ON_INSTALL {
            app.as_ref().get_ref().drive.activate();
        }
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.as_ref().get_ref().peers.state.shutdown.is_open()
            && let Some(proof) = Self::PREPARE
        {
            Cycle::prepare(
                app.as_mut(),
                turn.reborrow(),
                driver.context().state_token(),
                proof,
            );
        }
        shutdown::Drain::drain(app.as_mut(), turn.reborrow(), &mut *driver);
        let mut fields = app.project();
        if let Some(owner) = fields.peers.state.app.maintenance() {
            owner.park(Park {
                work: turn.reborrow().app(),
                regions: driver.context().regions_mut(),
            });
        }
        fields
            .drive
            .run(fields.peers, turn.reborrow(), driver, false);
        fields.peers.flush_recv(turn, driver);
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if let state::Start::Started = app.as_mut().project().peers.state.shutdown.begin() {
            shutdown::Drain::stop(app.as_mut());
            if let Some(owner) = app.as_mut().session_mut().stopping() {
                owner.stop();
            }
        }
        shutdown::Drain::drain(app, turn, &mut *driver);
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let Peers { links, state } = app.project().peers;
        if let Some(side) = X::SIDE {
            state.side.finish(side, &mut state.liveness, finish);
        }
        links.finish(&mut state.app, finish);
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let cycle = if STOP {
            ControlFlow::Continue(())
        } else {
            if Cycle::is_retiring(app) {
                return ControlFlow::Break(());
            }
            let cycle = Cycle::wait(app, &view.regions().1, waits.as_deref_mut());
            if cycle.is_break() {
                waits = None;
            }
            cycle
        };
        let this = app.project_ref();
        let Peers { links, state } = this.peers;
        let pool = &links.pool;
        if STOP && state.shutdown.is_draining() {
            return ControlFlow::Break(());
        }
        if !pool.is_send_idle()
            || pool.slab.pending() != 0
            || Runtime::is_ready(&pool.runtime)
            || pool.egress.lanes.pool.credit.has_work()
            || X::is_runnable(&state.side, &state.liveness)
            || (state.shutdown.is_open() && state.controller.is_runnable(&this.drive.retry))
        {
            return ControlFlow::Break(());
        }
        let io = waits.is_some() && (!pool.slab.is_empty() || X::has_io(&state.liveness));
        state
            .app
            .progress(&view.regions().0, view.clock(), waits.as_deref_mut())?;
        if io && let Some(waits) = waits {
            waits.event(view.regions().0.proof());
        }
        cycle
    }

    fn dispatch<'event>(
        this: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let fields = this.project();
        let drive = fields.drive;
        let peers = fields.peers;
        let primary = table::Capacity::from(peers.links.primary);
        let work = turn.reborrow();
        match event.select() {
            Selected::RecvData(m) => peers.data(drive.target(), m, work, driver),
            Selected::RecvEof(m) => peers.control::<true, _, _>(drive.target(), m, work, driver),
            Selected::RecvCancelled(m) => {
                peers.control::<false, _, _>(drive.target(), m, work, driver)
            }
            Selected::RecvStarved(m) => {
                peers.control::<false, _, _>(drive.target(), m, work, driver)
            }
            Selected::RecvExhausted(m) => {
                peers.control::<false, _, _>(drive.target(), m, work, driver)
            }
            Selected::RecvFailed(m) => {
                peers.control::<false, _, _>(drive.target(), m, work, driver)
            }
            Selected::Send(m) => {
                if let Some(side) = X::SIDE
                    && !primary.contains(m.get().token().slot())
                {
                    let state = &mut peers.state;
                    if let Err(m) =
                        state
                            .side
                            .send(side, &mut state.liveness, drive.target(), m, driver)
                    {
                        return ControlFlow::Break(m.dispatch());
                    }
                } else {
                    let ((token, result), vacant) = m.take_routed();
                    drop(vacant);
                    transfer::complete(peers, drive.target(), token, result, work, driver);
                }
            }
            Selected::Socket(m) => {
                let state = &mut peers.state;
                if let Some(side) = X::SIDE
                    && !primary.contains(m.get().token().slot())
                {
                    state.side.socket(
                        side,
                        &mut state.liveness,
                        drive.target(),
                        m.into_slot(),
                        driver,
                    );
                } else {
                    peers
                        .links
                        .socket(state, drive.target(), m.into_slot(), work, driver);
                }
            }
            Selected::Connect(m) => {
                let state = &mut peers.state;
                let result = if let Some(side) = X::SIDE
                    && !primary.contains(m.get().token().slot())
                {
                    state
                        .side
                        .connect(side, &mut state.liveness, drive.target(), m, driver)
                } else {
                    peers.links.try_connect(state, &drive, m, work, driver)
                };
                if let Err(m) = result {
                    return ControlFlow::Break(m.dispatch());
                }
            }
            other => return ControlFlow::Break(other.dispatch()),
        }
        peers.flush_recv(turn.reborrow(), driver);
        let state = &mut peers.state;
        let target = drive.target();
        if let Some(side) = X::SIDE {
            state.side.resume(side, &mut state.liveness, target)
        }
        state.flush(&mut peers.links, target, turn, driver);
        ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        let mut fields = app.project();
        fields
            .peers
            .activate(target, fields.drive.target(), turn.reborrow(), driver);
        fields.drive.run(fields.peers, turn, driver, true);
        ControlFlow::Break(())
    }
}

// SAFETY: stopped quiescence leaves neither primary nor side operations awaiting dispatch.
unsafe impl<'w, 'd: 'w, ID, N, S, E, X, F> lending::raw::Resume<'d>
    for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
    Self: executor::raw::App<'d>,
{
}

impl<'w, 'd: 'w, ID, N, S, E, X, F> lending::Root<'d> for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID> + lending::Root<'d> + Unpin,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Provider = N::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(pin::Pin::new(&self.get_ref().peers.state.app))
    }
}
