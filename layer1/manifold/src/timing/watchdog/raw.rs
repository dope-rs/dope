use std::{convert::Infallible, ops::ControlFlow, pin, task};

use dope_core::{
    driver::{self, life, route::Identity, schedule, settings},
    executor, io,
};

use crate::timing::watchdog::Watchdog;

impl<'d, ID: Identity> executor::raw::Layout<'d> for Watchdog<'d, ID> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: the pinned timer registration and kernel timer remain owned by the
// exact installed application through shutdown and finalization.
unsafe impl<'d, ID: Identity> executor::raw::App<'d> for Watchdog<'d, ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;

    fn install(app: pin::Pin<&mut Self>, _: life::Install<'_, 'd>) {
        let this = app.project();
        if let Some(deadline) = *this.next {
            this.route.as_ref().arm(deadline);
        }
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let this = app.project();
        this.route.as_ref().cancel();
        *this.next = None;
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        if let Err(cause) = app.project().kernel.try_disarm(finish) {
            finish.fail_disarm(cause);
        }
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state
            && let Some(deadline) = *app.project_ref().next
        {
            waits.until(deadline);
        }
        ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: driver::route::Erased<'d, driver::route::kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let this = app.project();
        let Some(deadline) = this.next else {
            return true;
        };
        let now = driver.context().driver_ref().clock().now();
        if this.route.as_ref().poll(now) == task::Poll::Ready(()) {
            this.kernel.refresh();
        } else if this.route.as_ref().is_armed() {
            return true;
        }
        let next = now.clamp_add(*this.period);
        if next <= now {
            // The route is no longer armed; the kernel timer remains armed
            // until exact-root finalization even when protocol time cannot advance.
            *this.next = None;
            return true;
        }
        *deadline = next;
        this.route.as_ref().arm(next);
        true
    }
}
