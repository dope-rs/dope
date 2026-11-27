use std::{cell::Cell, ops::ControlFlow, pin::Pin, task};

use dope_core::{
    driver::{life, route, schedule, settings},
    executor::{raw, root},
    io,
};
use dope_manifold::client::attempt::{self, queue};
use dope_net::tcp::Tcp;

pub mod empty;

pub struct Cancellation<'source, 'd> {
    pub(crate) lease: Option<queue::Lease<'source, 'd, Tcp>>,
}

#[derive(Debug)]
pub struct Completed;

impl<'d> root::Root<'d> for Cancellation<'_, 'd> {
    type Output = Result<attempt::Id<'d>, Completed>;

    fn poll(context: root::Context<'_, 'd, Self>) -> task::Poll<Self::Output> {
        let (root, _, _, _) = context.into_parts();
        let Some(lease) = root.get_mut().lease.take() else {
            return task::Poll::Ready(Err(Completed));
        };
        let key = lease.id();
        lease.cancel();
        task::Poll::Ready(Ok(key))
    }
}

#[pin_project::pin_project]
pub struct Exhausted<'a, M> {
    #[pin]
    pub(crate) inner: M,
    pub(crate) exhaust: &'a Cell<bool>,
}

impl<'d, M: raw::Layout<'d>> raw::Layout<'d> for Exhausted<'_, M> {
    type Scope = M::Scope;
    type ParkPlan = ();
}

// SAFETY: each operation retains the same pinned owner and all of its loans.
unsafe impl<'d, M: raw::App<'d, ParkPlan = ()>> raw::App<'d> for Exhausted<'_, M> {
    const ROUTES: settings::Routes = M::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = M::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = M::WAKE_ROUTES;
    const COORDS: usize = M::COORDS;
    const PARK: bool = M::PARK;

    fn admit(
        app: Pin<&Self>,
        needs: &mut settings::claim::Needs,
    ) -> Result<(), settings::errors::Claim> {
        M::admit(app.project_ref().inner, needs)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: projection retains the same completed client lifetimes.
        unsafe { M::released(app.project().inner) };
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        M::install(app.project().inner, install);
    }

    fn has_dispatch_owner(app: Pin<&Self>, route: route::Route) -> bool {
        M::has_dispatch_owner(app.project_ref().inner, route)
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        M::finish(app.project().inner, install, finish);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = app.project();
        if this.exhaust.replace(false) {
            let _share = turn.reborrow().maint().share::<{ schedule::LIMIT }>();
            while turn.maint().permit().is_some() {}
            // SAFETY: quota exhaustion changes no owner or route proof.
            unsafe { M::park(this.inner, turn, &mut *driver) };
        } else {
            // SAFETY: projection retains the exact installed owner and its loans.
            unsafe { M::park(this.inner, turn, &mut *driver) };
        }
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: projection retains the target's installed owner and native loans.
        unsafe { M::activate(app.project().inner, target, turn, &mut *driver) }
    }

    fn dispatch<'event>(
        app: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        M::dispatch(app.project().inner, event, turn, &mut *driver)
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        M::shutdown(app.project().inner, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        M::progress::<STOP>(app.project_ref().inner, view, state)
    }
}
