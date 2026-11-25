use std::{marker, mem, ops, pin};

use dope_core::driver::{self, schedule, settings};

use super::forward;
use crate::{executor, topology::lending};

#[pin_project::pin_project]
#[repr(transparent)]
pub struct Owner<S, T> {
    #[pin]
    stored: S,
    app: marker::PhantomData<T>,
}

impl<S, T> Owner<S, T> {
    pub(crate) const fn new(stored: S) -> Self {
        Self {
            stored,
            app: marker::PhantomData,
        }
    }
}

// SAFETY: the pinned stored projection remains unchanged for the entire lifecycle.
unsafe impl<S: lending::raw::Project<App = T>, T> lending::raw::Project for Owner<S, T> {
    type App = T;

    fn shared(self: pin::Pin<&Self>) -> pin::Pin<&Self::App> {
        self.project_ref().stored.shared()
    }

    fn exclusive(self: pin::Pin<&mut Self>) -> pin::Pin<&mut Self::App> {
        self.project().stored.exclusive()
    }
}

impl<'d, S, T> executor::raw::Layout<'d> for Owner<S, T>
where
    T: executor::raw::Layout<'d>,
{
    type ParkPlan = <T as executor::raw::Layout<'d>>::ParkPlan;
}

// SAFETY: lifecycle traversal retains one exact pinned application. Its storage
// is released once after final traversal, before its enclosing owner is finished.
unsafe impl<'d, S, T> executor::raw::App<'d> for Owner<S, T>
where
    S: lending::raw::Project<App = T>,
    T: executor::raw::App<'d>,
    Self: executor::raw::Finishes<'d, Self>,
{
    const ROUTES: settings::Routes = T::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = T::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = T::WAKE_ROUTES;
    const COORDS: usize = <T as executor::raw::App<'d>>::COORDS;
    const PARK: bool = T::PARK;

    fn select_park() -> Self::ParkPlan {
        <T as executor::raw::App<'d>>::select_park()
    }

    fn prepare_park(
        app: pin::Pin<&Self>,
        plan: &mut Self::ParkPlan,
    ) -> Option<executor::raw::Count> {
        <T as executor::raw::App<'d>>::prepare_park(lending::raw::Project::shared(app), plan)
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        plan: &mut Self::ParkPlan,
        park: executor::raw::Park<'driver, 'turn, 'd>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: this owner preserves the same prepared plan and pinned projection.
        unsafe { forward::park(app, plan, park) }
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        activate: executor::raw::Activate<'driver, 'turn, 'd>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: this owner retains the installed application and its wake routes.
        unsafe { forward::activate(app, activate) }
    }

    fn admit(
        app: pin::Pin<&Self>,
        needs: &mut settings::claim::Needs,
    ) -> Result<(), settings::errors::Claim> {
        T::admit(lending::raw::Project::shared(app), needs)
    }

    unsafe fn released(app: pin::Pin<&mut Self>) {
        // SAFETY: this projection retains the exact owner whose external clients ended.
        unsafe { T::released(lending::raw::Project::exclusive(app)) };
    }

    fn install<'app, 'owner>(
        call: executor::raw::Install<'app, 'owner, 'd, Self>,
    ) -> executor::raw::Install<'app, 'owner, 'd, Self> {
        forward::install(call)
    }

    fn has_dispatch_owner(app: pin::Pin<&Self>, route: driver::route::Route) -> bool {
        T::has_dispatch_owner(lending::raw::Project::shared(app), route)
    }

    fn dispatch<'event>(
        app: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd>,
        turn: schedule::Turn<'_, 'd>,
        driver: driver::Context<'_, 'd>,
    ) -> ops::ControlFlow<executor::raw::Occupied<'event, 'd>> {
        T::dispatch(lending::raw::Project::exclusive(app), event, turn, driver)
    }

    fn shutdown<'app, 'turn, 'driver>(
        call: executor::raw::Shutdown<'app, 'turn, 'driver, 'd, Self>,
    ) -> executor::raw::Shutdown<'app, 'turn, 'driver, 'd, Self> {
        forward::shutdown(call)
    }

    fn finish<'app, 'finish, 'owner, 'epoch>(
        call: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        <Self as executor::raw::Finishes<'d>>::call(call)
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        waits: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        T::progress::<STOP>(lending::raw::Project::shared(app), view, waits)
    }
}

impl<'d, T> executor::raw::Finishes<'d, Self> for lending::raw::Borrowed<'_, T>
where
    T: executor::raw::App<'d>,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        call: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        forward::finish(call)
    }
}

impl<'d, T> executor::raw::Finishes<'d, Self> for Owner<mem::ManuallyDrop<T>, T>
where
    T: executor::raw::App<'d>,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        call: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (mut app, install, finish) = forward::finish(call).into_parts();
        // SAFETY: final traversal completed and this private lifecycle wrapper
        // is never projected again before its enclosing application is destroyed.
        unsafe { mem::ManuallyDrop::drop(app.as_mut().project().stored.get_unchecked_mut()) };
        executor::raw::Finish::new(app, install, finish)
    }
}
