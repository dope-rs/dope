use std::{ops::ControlFlow, pin, task};

use dope_core::driver::{route, route::Identity, schedule};
use dope_runtime::executor;

use crate::{app::dispatch, timing::watchdog::Watchdog};

// SAFETY: the pinned timer registration and kernel timer remain owned by the
// exact installed application through shutdown and finalization.
unsafe impl<'d, ID: Identity> dispatch::raw::Manifold<'d> for Watchdog<'d, ID> {
    const COORDS: usize = 0;

    type Route = ID;
    type Dispatch = dispatch::raw::Omit;
    type Install = dispatch::raw::Plain;
    type Finish = Self;
    type Activate = dispatch::raw::Plain;
    type PrePark = dispatch::raw::Plain;
    type Shutdown = dispatch::raw::Plain;

    unsafe fn pre_park<'a, 'turn>(
        self: pin::Pin<&'a mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> pin::Pin<&'a mut Self> {
        self
    }

    fn shutdown<'a, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> pin::Pin<&'a mut Self> {
        let this = self.as_mut().project();
        this.route.as_ref().cancel();
        *this.next = None;
        self
    }

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state
            && let Some(deadline) = *self.project_ref().next
        {
            waits.until(deadline);
        }
        ControlFlow::Continue(())
    }
}

// SAFETY: the pinned timer registration and kernel timer remain owned by the
// exact installed application through every activation.
unsafe impl<'d, ID: Identity> dispatch::raw::Activate<'d, ID> for Watchdog<'d, ID> {
    type Access = dispatch::raw::Plain;

    unsafe fn activate<'turn>(
        self: pin::Pin<&mut Self>,
        _: route::Target<'d, ID>,
        _: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Access>,
    ) {
        let this = self.project();
        let Some(deadline) = this.next else {
            return;
        };
        let now = driver.driver_ref().clock().now();
        if this.route.as_ref().poll(now) == task::Poll::Ready(()) {
            this.kernel.refresh(driver.reborrow());
        } else if this.route.as_ref().is_armed() {
            return;
        }
        let next = now.clamp_add(*this.period);
        if next <= now {
            // The route is no longer armed; the kernel timer remains armed
            // until exact-root finalization even when protocol time cannot advance.
            *this.next = None;
            return;
        }
        *deadline = next;
        this.route.as_ref().arm(next);
    }
}
