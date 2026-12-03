use dope_core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin::Pin};

use dope_core::{
    Errno,
    driver::{
        life::{self, finish},
        schedule, settings,
    },
};
use dope_core::{client, executor, topology::lending};

/// Lifecycle digits: install 1, stop 2, finish 3, drop 4, client drop 5, park 6.
pub struct Observer<'a, const COORDS: usize> {
    pub events: &'a Cell<u64>,
    pub stalled: bool,
    pub cause: Errno,
}

impl<'d, const COORDS: usize> executor::raw::Layout<'d> for Observer<'_, COORDS> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: this fixture owns no routes or native operations. Every lifecycle
// visit preserves its exact pinned owner and the authority supplied by Runtime.
unsafe impl<'d, const COORDS: usize> executor::raw::App<'d> for Observer<'_, COORDS> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = COORDS;
    const PARK: bool = true;

    fn install(app: Pin<&mut Self>, _: life::Install<'_, 'd>) {
        record(app.events, 1);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = waits
            && STOP
            && app.stalled
        {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The runtime retains this exact installed owner and its admitted park plan.
    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.events.get() & 0xf != 6 {
            record(app.events, 6);
        }
    }

    fn shutdown(
        app: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        record(app.events, 2);
    }

    fn finish(
        app: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        record(app.events, 3);
        finish.fail_disarm(app.cause);
    }
}

impl<const COORDS: usize> Drop for Observer<'_, COORDS> {
    fn drop(&mut self) {
        record(self.events, 4);
    }
}

// SAFETY: after quiescence the observer retains only its borrowed Cell and
// exact error value; neither it nor its client submits native cleanup work.
unsafe impl<'d> lending::raw::Resume<'d> for Observer<'_, 0> {}

pub struct Client<'app, 'd: 'app, 'a>(client::Bound<'app, 'd, Observer<'a, 0>, &'a Cell<u64>>);

impl<'d, 'a> client::Provider<'d> for Observer<'a, 0> {
    type Client<'app>
        = Client<'app, 'd, 'a>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (owner, bound) = context.into_parts();
        Client(bound.bind(owner.events))
    }
}

impl Drop for Client<'_, '_, '_> {
    fn drop(&mut self) {
        record(&self.0, 5);
    }
}

#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct Child<'state, 'app, 'd: 'app, 'a> {
    #[dispatcher(state)]
    pub client: Pin<&'state Client<'app, 'd, 'a>>,
}

pub struct Output<'a>(pub &'a Cell<bool>);

impl Drop for Output<'_> {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

fn record(events: &Cell<u64>, digit: u64) {
    events.set((events.get() << 4) | digit);
}
