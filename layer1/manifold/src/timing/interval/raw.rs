use std::{convert::Infallible, ops::ControlFlow, pin, task};

use dope_core::{
    control,
    driver::{self, route::Identity, schedule, settings},
    executor, io, topology,
};

use crate::timing::interval::{Cadence, Control, Interval, PERIOD, Tick};

// SAFETY: Control only consumes a coalesced tick and keeps the owner pinned.
unsafe impl<'d, ID: Identity> control::Control<'d> for Interval<'d, ID> {
    type View<'step>
        = Control<'step, 'd, ID>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Control { inner: owner }
    }
}

impl<'d, ID: Identity> executor::raw::Layout<'d> for Interval<'d, ID> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: Registration owns all timer linkage and ready is generation checked.
unsafe impl<'d, ID: Identity> executor::raw::App<'d> for Interval<'d, ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = app.project();
        if this.route.as_ref().is_armed() {
            return;
        }
        let deadline = match *this.cadence {
            Cadence::Next(deadline) => deadline,
            Cadence::Starting => {
                let now = driver.context().driver_ref().clock().now();
                let deadline = now.clamp_add(PERIOD);
                if deadline <= now {
                    *this.cadence = Cadence::Stopped;
                    return;
                }
                *this.cadence = Cadence::Next(deadline);
                deadline
            }
            Cadence::Stopped => return,
        };
        this.route.as_ref().arm(deadline);
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl io::Report>,
    ) {
        let this = app.project();
        this.route.as_ref().cancel();
        *this.tick = Tick::Empty;
        *this.cadence = Cadence::Stopped;
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state
            && let Cadence::Next(deadline) = *app.project_ref().cadence
        {
            waits.until(deadline);
        }
        ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: driver::route::Erased<'d, driver::route::kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let this = app.project();
        let Cadence::Next(previous) = *this.cadence else {
            return true;
        };
        let now = driver.context().driver_ref().clock().now();
        if this.route.as_ref().poll(now) == task::Poll::Ready(()) {
            *this.tick = Tick::Ready;
            *this.cadence = Self::next(previous, now).map_or(Cadence::Stopped, Cadence::Next);
        }
        true
    }
}

// SAFETY: shutdown cancels the timer registration and clears the tick before
// reporting quiescence; no retained native operation belongs to the interval.
unsafe impl<'d, ID: Identity> topology::lending::raw::Resume<'d> for Interval<'d, ID> {}
