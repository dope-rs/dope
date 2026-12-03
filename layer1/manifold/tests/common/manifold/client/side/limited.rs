use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{
        life::{self, finish::Finish},
        route::{self, kind::Any},
        schedule,
        settings::{self, claim::Needs, errors::Claim},
    },
    executor,
    topology::lending,
};

use crate::common::Reported;

#[pin_project::pin_project]
pub struct Limited<M> {
    #[pin]
    pub(crate) inner: M,
}

impl<'d, M: executor::raw::Layout<'d>> executor::raw::Layout<'d> for Limited<M> {
    type Scope = M::Scope;
    type ParkPlan = ();
}

// SAFETY: every lifecycle operation retains the same installed, pinned owner.
// The shared quota changes only its available maintenance work for this call.
unsafe impl<'d, M: executor::raw::App<'d, ParkPlan = ()>> executor::raw::App<'d> for Limited<M> {
    const ROUTES: settings::Routes = M::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = M::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = M::WAKE_ROUTES;
    const COORDS: usize = M::COORDS;
    const PARK: bool = M::PARK;

    fn admit(app: Pin<&Self>, needs: &mut Needs) -> Result<(), Claim> {
        M::admit(app.project_ref().inner, needs)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: the projected owner has the same completed client lifetimes.
        unsafe { M::released(app.project().inner) };
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        M::install(app.project().inner, install);
    }

    fn has_receiver(app: Pin<&Self>, route: route::Route) -> bool {
        M::has_receiver(app.project_ref().inner, route)
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        M::finish(app.project().inner, install, finish);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let _share = turn.maint().share::<{ schedule::LIMIT }>();
        // SAFETY: projection retains the exact installed owner and all loans.
        unsafe { M::park(app.project().inner, turn, &mut *driver) };
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: projection retains the target's installed owner and native loans.
        unsafe { M::activate(app.project().inner, target, turn, &mut *driver) }
    }

    fn dispatch<'event>(
        app: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        M::dispatch(app.project().inner, event, turn, &mut *driver)
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        let _share = turn.maint().share::<{ schedule::LIMIT }>();
        M::shutdown(app.project().inner, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        M::progress::<STOP>(app.project_ref().inner, view, state)
    }
}

// SAFETY: the wrapper forwards complete shutdown, quiescence and finalization.
unsafe impl<'d, M: lending::raw::Resume<'d, ParkPlan = ()>> lending::raw::Resume<'d>
    for Limited<M>
{
}
