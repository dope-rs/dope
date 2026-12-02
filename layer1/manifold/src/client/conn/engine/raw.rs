use std::{marker::PhantomData, ops::ControlFlow, pin};

use dope_core::{
    driver::{self, life, route::Identity, schedule, settings},
    executor, io,
    topology::lending,
};

use crate::{
    app::{env, receive::ingress::Ingress},
    client::{
        app, attempt,
        conn::engine::{
            self, drive, liveness,
            ops::{close, fail, opens},
            shutdown,
            transfer::send,
        },
        side::{self, complete::Complete, mode::Mode},
    },
    network::{
        client::cycle::Cycle,
        connection::pool::{
            self,
            recv::{delivery, input, storage::queue::Ops as _},
        },
        wire,
    },
    service::bindings::failures,
};

impl<'w, 'd: 'w, ID, N, S, E, X, F> executor::raw::Layout<'d>
    for engine::Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: the engine retains each admitted primary and side operation through final completion.
unsafe impl<'w, 'd: 'w, ID, N, S, E, X, F> executor::raw::App<'d>
    for engine::Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
    X: Complete<'w, 'd, ID, N, S, E, F>,
    (S::Mode, X): drive::phase::Sequence,
    F: failures::Source<N>,
    F::Sink: failures::end::Sink<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as wire::receive::Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, input::Ingress<E::Wire, crate::app::receive::Owned>>,
    Self: Cycle<'d>
        + shutdown::Drain<'d>
        + opens::Phase<'d>
        + Ingress<
            'd,
            ID,
            (
                input::Retained,
                wire::receive::publication::Receipt<E::Wire, N::Receipt>,
            ),
        >,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn install(app: pin::Pin<&mut Self>, _: life::Install<'_, 'd>) {
        if S::WAKE_ON_INSTALL {
            app.as_ref().wake_control();
        }
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.as_ref().is_open() {
            Cycle::prepare(
                app.as_mut(),
                turn.reborrow(),
                driver.context().state_token(),
            );
        }
        shutdown::Drain::drain(app.as_mut(), turn.reborrow(), &mut *driver);
        app.as_mut()
            .project()
            .state
            .app
            .park(turn.reborrow().app(), driver.context().regions_mut());
        app.as_mut().run(turn.reborrow(), &mut *driver, false);
        app.flush_receive(turn, driver);
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        shutdown::Drain::begin(app.as_mut());
        shutdown::Drain::drain(app, turn, &mut *driver);
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let this = app.project();
        X::finish(&this.state.side, &mut this.state.liveness, finish);
        this.links.finish(this.state, finish);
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
        let state = this.state;
        if STOP && state.shutdown.is_draining() {
            return ControlFlow::Break(());
        }
        if !this.links.pool.pending.is_empty()
            || (this.links.pool.pending.has_waiting()
                && <E::Wire as wire::Spec>::has_send_capacity(&this.links.pool.runtime))
            || this.links.pool.slab.pending() != 0
            || wire::open::Runtime::is_ready(&this.links.pool.runtime)
            || this.links.pool.egress.lanes.pool.credit.has_work()
            || X::is_runnable(&state.side, &state.liveness)
            || (state.shutdown.is_open() && state.controller.is_runnable(&this.drive.retry))
        {
            return ControlFlow::Break(());
        }
        let io =
            waits.is_some() && (!this.links.pool.slab.is_empty() || X::has_io(&state.liveness));
        state
            .app
            .progress(&view.regions().0, view.clock(), waits.as_deref_mut())?;
        if io && let Some(waits) = waits {
            waits.event(view.regions().0.proof());
        }
        cycle
    }

    fn dispatch<'event>(
        mut this: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        use io::event::Selected;

        match event.select() {
            Selected::RecvData(member) => {
                <Self as Ingress<
                    'd,
                    ID,
                    (
                        input::Retained,
                        wire::receive::publication::Receipt<E::Wire, N::Receipt>,
                    ),
                >>::data(this.as_mut(), member, turn.reborrow(), &mut *driver)?;
            }
            Selected::RecvEof(member) => {
                this.as_mut()
                    .receive_control::<true, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvCancelled(member) => {
                this.as_mut()
                    .receive_control::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvExhausted(member) => {
                this.as_mut()
                    .receive_control::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvStarved(member) => {
                this.as_mut()
                    .receive_control::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvFailed(member) => {
                this.as_mut()
                    .receive_control::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::Send(member) => {
                if let Err(member) =
                    Complete::send(this.as_mut(), member, turn.reborrow(), &mut *driver)
                {
                    return ControlFlow::Break(member.into_dispatch());
                }
            }
            Selected::Socket(member) => {
                Complete::socket(
                    this.as_mut(),
                    member.into_occupied(),
                    turn.reborrow(),
                    &mut *driver,
                );
            }
            Selected::Connect(member) => {
                if let Err(member) =
                    Complete::connect(this.as_mut(), member, turn.reborrow(), &mut *driver)
                {
                    return ControlFlow::Break(member.into_dispatch());
                }
            }
            other => return ControlFlow::Break(other.into_dispatch()),
        }
        this.as_mut().flush_receive(turn.reborrow(), driver);
        Complete::flush(this, turn, &mut *driver);
        ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        <Self as Ingress<
            'd,
            ID,
            (
                input::Retained,
                wire::receive::publication::Receipt<E::Wire, N::Receipt>,
            ),
        >>::resume(app.as_mut(), target, turn.reborrow(), driver);
        {
            let this = app.as_mut().project();
            let connections = &mut *this.links.pool;
            let state = this.state;
            let wake = this.drive.target();
            let key = pool::Key::from_target(target);
            if let Ok((mut resident, recv)) = connections.slab.try_entry(key) {
                let slot = &mut **resident.get_mut();
                if let Some(active) = &mut slot.state.phase
                    && <N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::wake(
                        &mut active.conn,
                    )
                    && !slot.is_closing()
                {
                    slot.state.work.request_next();
                }
                connections.pending.bound(key).wake();
                let queued = recv.storage.has_queued();
                let (lane, queue) = connections.egress.lanes.bind_mut(key);
                <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit_admitted::<
                    false,
                    true,
                    S,
                    E,
                    X,
                >(
                    &mut state.app,
                    &mut state.controller,
                    slot,
                    connections.pending.bound(key),
                    queue,
                    lane,
                    &connections.egress.flights,
                    &connections.flights,
                    &mut state.liveness,
                    wake,
                    queued,
                    turn.reborrow(),
                    driver.context(),
                );
                if let Some(reason) = close::ready(&state.app, &**resident.get(), driver.context())
                {
                    drop(close::close_entry::<true, _, _, _, _, _, _>(
                        state,
                        wake,
                        resident,
                        recv,
                        reason,
                        &connections.flights,
                        &mut connections.egress,
                        &mut connections.runtime,
                        &connections.pending,
                        turn.reborrow(),
                        driver,
                    ));
                }
            }
        }
        app.run(turn, driver, true);
        true
    }
}

// SAFETY: stopped quiescence leaves neither primary nor side operations awaiting dispatch.
unsafe impl<'w, 'd: 'w, ID, N, S, E, X, F> lending::raw::Resume<'d>
    for engine::Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
    Self: executor::raw::App<'d>,
{
}

impl<'w, 'd: 'w, ID, N, S, E, X, F> lending::Root<'d> for engine::Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID> + lending::Root<'d> + Unpin,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: side::mode::Mode<'d, ID>,
{
    type Provider = N::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(pin::Pin::new(&self.get_ref().state.app))
    }
}
