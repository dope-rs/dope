use std::{marker::PhantomData, ops::ControlFlow, pin};

use dope_core::{
    driver::{self, life, route::Identity, schedule, settings},
    executor, io,
    topology::lending,
};

use crate::{
    app::{Park, env, receive::ingress::Ingress},
    client::{
        app, attempt,
        conn::engine::{
            self, drive, liveness,
            ops::{close, connect::Connect, fail},
            shutdown,
            transfer::{flush::Flush, send, wakes},
        },
        side::{complete::Complete, mode::Mode},
    },
    network::connection::pool::{self, recv::input},
};

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> executor::raw::Layout<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: the engine retains each admitted primary and side operation through final completion.
unsafe impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> executor::raw::App<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Continuation: Flush<'w, 'd, ID, A, S, E, X> + liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>
        + Complete<'w, 'd, ID, A, S, E>
        + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    Self: shutdown::Drain<'d>
        + Ingress<
            'd,
            ID,
            (
                <A::Input as input::Mode<A::Wire>>::Kind,
                <A::Input as input::Mode<A::Wire>>::Receipt,
            ),
        > + drive::Run<'d>
        + wakes::Completion<'d>
        + Connect<'d, ID, A, S, E>,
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
        shutdown::Drain::drain(app.as_mut(), turn.reborrow(), &mut *driver);
        {
            let this = app.as_mut().project();
            this.app.park(&mut Park::new(
                turn.reborrow().app(),
                driver.context().regions_mut(),
            ));
        }
        drive::Run::run(app.as_mut(), turn.reborrow(), &mut *driver, false);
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
        X::finish(this.side, &mut this.links.liveness, finish);
        this.links.finish(this.app, finish);
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = app.project_ref();
        if STOP && this.shutdown.is_draining() {
            return ControlFlow::Break(());
        }
        if !this.links.pool.pending.is_empty()
            || (this.links.pool.pending.has_waiting()
                && <<A::Wire as crate::network::wire::Spec>::Send as crate::network::wire::send::Policy<A::Wire>>::has_capacity(&this.links.pool.runtime))
            || this.links.pool.slab.pending() != 0
            || crate::network::wire::open::Runtime::is_ready(&this.links.pool.runtime)
            || this.links.pool.egress.lanes.pool.credit.has_work()
            || X::is_runnable(this.side, &this.links.liveness)
            || (this.shutdown.is_open() && this.controller.is_runnable(&this.drive.retry))
        {
            return ControlFlow::Break(());
        }
        let io = state.is_some()
            && (!this.links.pool.slab.is_empty() || X::has_io(&this.links.liveness));
        this.app
            .progress(&view.regions().0, view.clock(), state.as_deref_mut())?;
        if io && let Some(waits) = state {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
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
                        <A::Input as input::Mode<A::Wire>>::Kind,
                        <A::Input as input::Mode<A::Wire>>::Receipt,
                    ),
                >>::data(this.as_mut(), member, turn.reborrow(), &mut *driver)?;
            }
            Selected::RecvEof(member) => this.as_mut().receive_control::<true, _, _>(
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvCancelled(member) => this.as_mut().receive_control::<false, _, _>(
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvExhausted(member) => this.as_mut().receive_control::<false, _, _>(
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvStarved(member) => this.as_mut().receive_control::<false, _, _>(
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::RecvFailed(member) => this.as_mut().receive_control::<false, _, _>(
                member,
                turn.reborrow(),
                &mut *driver,
            ),
            Selected::Send(member) => {
                if let Err(member) =
                    Complete::send(this.as_mut(), member, turn.reborrow(), &mut *driver)
                {
                    return ControlFlow::Break(member.into_dispatch());
                }
            }
            Selected::Socket(member) => {
                let done = member.into_occupied();
                Complete::socket(this.as_mut(), done, turn.reborrow(), &mut *driver);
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
                <A::Input as input::Mode<A::Wire>>::Kind,
                <A::Input as input::Mode<A::Wire>>::Receipt,
            ),
        >>::resume(app.as_mut(), target, turn.reborrow(), driver);
        {
            let this = app.as_mut().project();
            let liveness::Links { pool, liveness, .. } = this.links;
            let connections = &mut **pool;
            let mut context = engine::Context {
                app: this.app,
                controller: this.controller,
                liveness,
                shutdown: this.shutdown,
                target: this.drive.target(),
            };
            let key = pool::Key::from_target(target);
            if let Ok((mut resident, recv)) = connections.slab.try_entry(key) {
                <A::Continuation as liveness::Inspection<'d, ID, A>>::wake(
                    context.app,
                    &mut **resident.get_mut(),
                );
                connections.pending.bound(key).wake();
                drop(
                    <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<
                        false,
                        true,
                        S,
                        E,
                        X,
                    >(
                        &mut context,
                        resident,
                        recv,
                        &connections.flights,
                        &mut connections.egress,
                        &mut connections.runtime,
                        &connections.pending,
                        turn.reborrow(),
                        driver,
                    ),
                );
            }
        }
        drive::Run::run(app, turn, driver, true);

        true
    }
}

// SAFETY: stopped quiescence leaves neither primary nor side operations awaiting dispatch.
unsafe impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> lending::raw::Resume<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
    Self: executor::raw::App<'d>,
{
}
