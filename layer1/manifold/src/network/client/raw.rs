use std::{marker::PhantomData, ops::ControlFlow, pin};

use dope_core::{driver::{self, life, route::Identity, schedule, settings}, executor, io, topology::lending};
use dope_net::Transport;
use session::policy;

use crate::{
    app::env,
    client::{session, side},
    network::client::{Connector, cycle::Cycle},
    service::{discover, sync},
};

impl<'w, 'd: 'w, ID: Identity, const MAX: usize, N, R, I, E, const ENDPOINTS: usize, D, O> executor::raw::Layout<'d> for Connector<'w, 'd, ID, MAX, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Parser<'d, ID>,
    E: env::Spec, E::Transport: Transport,
    I: Eq, R: sync::Policy, D: discover::Driver<'d>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: every operation preserves the same pinned engine and discovery owner.
unsafe impl<'w, 'd: 'w, ID: Identity, const MAX: usize, N, R, I, E, const ENDPOINTS: usize, D, O> executor::raw::App<'d> for Connector<'w, 'd, ID, MAX, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Target<'d, ID, MAX> + policy::Compatible<'w, 'd, E::Wire, ID>,
    E: env::Spec, E::Wire: 'd, E::Transport: Transport,
    I: Eq, R: sync::Policy, D: discover::Driver<'d>,
    Self: Cycle<'d>,
    super::Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, D::Feedback, side::Disabled>:
        executor::raw::App<'d, Scope = PhantomData<ID>>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where 'd: 'driver + 'turn {
        if app.as_ref().project_ref().engine.is_open() {
            Cycle::prepare(app.as_mut(), turn.reborrow(), driver.context().state_token());
        }
        // SAFETY: the projection retains this connector's installation and route authority.
        unsafe { executor::raw::App::park(app.project().engine, turn, &mut *driver) };
    }

    fn shutdown(
        app: pin::Pin<&mut Self>, turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        executor::raw::App::shutdown(app.project().engine, turn, &mut *driver);
    }

    fn finish(
        app: pin::Pin<&mut Self>, install: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        executor::raw::App::finish(app.project().engine, install, finish);
    }

    fn dispatch<'event>(
        app: pin::Pin<&mut Self>, event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>, driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        executor::raw::App::dispatch(app.project().engine, event, turn, &mut *driver)
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool where 'd: 'driver + 'turn {
        // SAFETY: the same pinned engine owns this connector's canonical route.
        unsafe { executor::raw::App::activate(app.project().engine, target, turn, &mut *driver) }
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = app.project_ref();
        if STOP {
            return executor::raw::App::progress::<true>(this.engine, view, state);
        }
        if this.engine.control().is_retiring() {
            return ControlFlow::Break(());
        }
        let cycle = Cycle::wait(app, &view.regions().1, state.as_deref_mut());
        let engine = executor::raw::App::progress::<false>(
            this.engine,
            view,
            if cycle.is_continue() { state } else { None },
        );
        cycle?;
        engine
    }
}

// SAFETY: stopped quiescence delegates to the exact engine with no discovery-owned native I/O.
unsafe impl<'w, 'd: 'w, ID: Identity, const MAX: usize, N, R, I, E, const ENDPOINTS: usize, D, O> lending::raw::Resume<'d> for Connector<'w, 'd, ID, MAX, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Target<'d, ID, MAX> + policy::Compatible<'w, 'd, E::Wire, ID>,
    E: env::Spec, E::Wire: 'd, E::Transport: Transport,
    I: Eq, R: sync::Policy, D: discover::Driver<'d>,
    Self: executor::raw::App<'d>,
    super::Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, D::Feedback, side::Disabled>:
        lending::raw::Resume<'d>,
{}
