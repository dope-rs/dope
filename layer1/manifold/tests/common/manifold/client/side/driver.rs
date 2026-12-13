use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{
        life,
        route::{self, indices::SlotIndex, kind::Any},
        schedule,
        settings::{self, claim::Needs, errors::Claim},
    },
    executor::{self, session::Permit},
    topology::lending,
};

use crate::common::Reported;
use dope_manifold::client::conn::{self, engine};

#[pin_project::pin_project]
pub struct Driver<M, S = ()> {
    #[pin]
    pub(crate) inner: M,
    pub(crate) state: S,
}

impl<M> Driver<M> {
    pub fn limited(inner: M) -> Self {
        Self { inner, state: () }
    }
}

pub struct Step<'a, 'i, 'd, M: 'i, R, K = ()> {
    inner: Pin<&'a mut M>,
    turn: schedule::Turn<'a, 'd>,
    driver: &'a mut life::Lifecycle<'d, R>,
    permit: Permit<'i, 'd>,
    target: K,
}

impl<'a, 'i, 'd, M: executor::raw::App<'d> + 'i, R: Report<Event = Reported>, K>
    Step<'a, 'i, 'd, M, R, K>
{
    fn new(
        inner: Pin<&'a mut M>,
        turn: schedule::Turn<'a, 'd>,
        driver: &'a mut life::Lifecycle<'d, R>,
        permit: Permit<'i, 'd>,
        target: K,
    ) -> Self {
        Self {
            inner,
            turn,
            driver,
            permit,
            target,
        }
    }

    pub fn turn(&self) -> schedule::Turn<'a, 'd> {
        self.turn
    }

    pub fn inspect(&self) -> (&M, &life::Lifecycle<'d, R>) {
        (&self.inner, self.driver)
    }

    pub fn park(&mut self) {
        unsafe { M::park(self.inner.as_mut(), self.turn, self.driver, self.permit) };
    }

    pub fn shutdown(&mut self) {
        M::shutdown(self.inner.as_mut(), self.turn, self.driver, self.permit);
    }

    pub fn dispatch<'e>(
        &mut self,
        done: Dispatch<'e, 'd, M::Scope>,
    ) -> ControlFlow<Dispatch<'e, 'd, M::Scope>> {
        M::dispatch(
            self.inner.as_mut(),
            done,
            self.turn,
            self.driver,
            self.permit,
        )
    }

    pub fn is_runnable(&mut self) -> bool {
        M::progress::<false>(
            self.inner.as_ref(),
            executor::raw::Progress::new(self.driver.context().regions_mut(), self.turn.clock()),
            None,
        )
        .is_break()
    }
}

impl<'d, P: engine::Spec<'d, 'd>, R> Step<'_, '_, 'd, engine::Machine<'d, 'd, P>, R> {
    pub fn wake(&mut self, live: conn::Id<'d, P::Id>) {
        assert!(self.inner.as_mut().control().try_wake(live).is_ok());
    }
}

impl<'a, 'i, 'd, M: executor::raw::App<'d> + 'i, R: Report<Event = Reported>>
    Step<'a, 'i, 'd, M, R, route::Erased<'d, Any>>
{
    pub fn slot(&self) -> SlotIndex {
        self.target.slot()
    }

    pub fn activate(mut self) -> (ControlFlow<()>, Step<'a, 'i, 'd, M, R>) {
        let result = unsafe {
            M::activate(
                self.inner.as_mut(),
                self.target,
                self.turn,
                self.driver,
                self.permit,
            )
        };
        let next = Step::new(self.inner, self.turn, self.driver, self.permit, ());
        (result, next)
    }
}

pub trait Scenario<'d, M: executor::raw::App<'d, ParkPlan = ()>> {
    fn park(&mut self, mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>) {
        step.park();
    }

    fn activate(
        &mut self,
        step: Step<'_, '_, 'd, M, impl Report<Event = Reported>, route::Erased<'d, Any>>,
    ) -> ControlFlow<()> {
        step.activate().0
    }

    fn dispatch<'e>(
        &mut self,
        mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>,
        done: Dispatch<'e, 'd, M::Scope>,
    ) -> ControlFlow<Dispatch<'e, 'd, M::Scope>> {
        step.dispatch(done)
    }

    fn shutdown(&mut self, mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>) {
        step.shutdown();
    }
}

impl<'d, M: executor::raw::App<'d, ParkPlan = ()>> Scenario<'d, M> for () {
    fn park(&mut self, mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>) {
        let _share = step.turn().maint().share::<{ schedule::LIMIT }>();
        step.park();
    }

    fn shutdown(&mut self, mut step: Step<'_, '_, 'd, M, impl Report<Event = Reported>>) {
        let _share = step.turn().maint().share::<{ schedule::LIMIT }>();
        step.shutdown();
    }
}

impl<'d, M: executor::raw::Layout<'d>, S> executor::raw::Layout<'d> for Driver<M, S> {
    type Scope = M::Scope;
    type ParkPlan = ();
}

// SAFETY: every lifecycle operation retains the same installed, pinned owner.
unsafe impl<'d, M: executor::raw::App<'d, ParkPlan = ()>, S: Scenario<'d, M>> executor::raw::App<'d>
    for Driver<M, S>
{
    type Access = ();
    const ROUTES: settings::Routes = M::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = M::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = M::WAKE_ROUTES;
    const WATCHDOG: bool = M::WATCHDOG;
    const COORDS: usize = M::COORDS;
    const PARK: bool = M::PARK;

    fn admit(app: Pin<&Self>, needs: &mut Needs) -> Result<(), Claim> {
        M::admit(app.project_ref().inner, needs)
    }

    fn child<'i>(app: Pin<&mut Self>) -> Option<Pin<&mut (impl executor::raw::App<'d> + 'i)>>
    where
        Self: 'i,
    {
        Some(app.project().inner)
    }

    fn has_receiver(app: Pin<&Self>, route: route::Route) -> bool {
        M::has_receiver(app.project_ref().inner, route)
    }

    unsafe fn park<'app, 'driver, 'turn, 'i>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        Self: 'i,
        'd: 'driver + 'turn,
    {
        let this = app.project();
        this.state
            .park(Step::new(this.inner, turn, driver, permit, ()));
    }

    unsafe fn activate<'app, 'driver, 'turn, 'i>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        permit: Permit<'i, 'd>,
    ) -> ControlFlow<()>
    where
        Self: 'i,
        'd: 'driver + 'turn,
    {
        let this = app.project();
        this.state
            .activate(Step::new(this.inner, turn, driver, permit, target))
    }

    fn dispatch<'event, 'i>(
        app: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        permit: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let this = app.project();
        this.state
            .dispatch(Step::new(this.inner, turn, driver, permit, ()), event)
    }

    fn shutdown<'i>(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let this = app.project();
        this.state
            .shutdown(Step::new(this.inner, turn, driver, permit, ()));
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        M::progress::<STOP>(app.project_ref().inner, view, state)
    }
}

impl<'d, M: lending::Resume<'d, ParkPlan = ()>> lending::Resume<'d> for Driver<M> {}
