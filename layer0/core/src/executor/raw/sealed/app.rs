use std::{marker, ops::ControlFlow, pin::Pin};

use dope_sys::io::reactor::event::Report;

use crate::{
    Reported,
    driver::{
        life::{self, Lifecycle, finish::Finish},
        route::{self, kind::Any},
        schedule::{Turn, Waits},
        settings::Routes,
    },
    executor::{self, Channel, Observer, Stage, session::Permit},
    io::event::Dispatch,
};

unsafe impl<'d, T: Observer<'d>> executor::raw::App<'d> for T {
    const DISPATCH_ROUTES: Routes = T::Scope::ROUTES;
    const WAKE_ROUTES: Routes = match T::WAKE {
        Some(id) => Routes::singleton_id(id),
        None => Routes::EMPTY,
    };
    type Access = ();
    const ROUTES: Routes = Self::DISPATCH_ROUTES.join(Self::WAKE_ROUTES).join(T::CLAIM);
    const PARK: bool = T::PARK;
    const COORDS: usize = T::COORDS;
    const WATCHDOG: bool = T::WATCHDOG;

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        T::installed(Stage::installed(app, &install));
    }

    unsafe fn park<'app, 'driver, 'turn, 'i>(
        app: Pin<&'app mut Self>,
        turn: Turn<'turn, 'd>,
        driver: &'driver mut Lifecycle<'d, impl Report<Event = Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        T::parked(app.into_ref(), turn, driver, permit);
    }

    unsafe fn activate<'app, 'driver, 'turn, 'i>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: Turn<'turn, 'd>,
        driver: &'driver mut Lifecycle<'d, impl Report<Event = Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        T::activated(app.into_ref(), target, turn, driver)
    }

    fn dispatch<'event, 'i>(
        app: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
        permit: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        T::delivered(app.into_ref(), event, turn, driver, permit)
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut Waits<'d>>,
    ) -> ControlFlow<()> {
        T::waiting::<STOP>(app, view, state)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        T::ended(Stage(app, marker::PhantomData));
    }

    fn shutdown<'i>(
        app: Pin<&mut Self>,
        turn: Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        T::stopping(app.into_ref(), turn, driver);
    }

    fn finish(
        app: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        T::finished(app, finish);
    }
}
