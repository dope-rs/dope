use crate::{app::creation, timing::timer};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self,
        life::{self, finish},
        route::{self, Identity, KeyTag, kind},
        schedule::{
            self,
            clock::{self, watchdog},
        },
        settings::{self, claim, demands, errors},
    },
    executor,
};
use o3::base::time::Positive;
use std::{convert::Infallible, marker, mem, ops::ControlFlow, pin, task};

#[derive(Clone, Copy)]
pub struct Config {
    period: Positive,
    deadline: Positive,
}

/// Exact startup-only driver layout for one watchdog timer route.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Layout<ID: Identity>(marker::PhantomData<fn() -> ID>);

impl<ID: Identity> Default for Layout<ID> {
    fn default() -> Self {
        Self(marker::PhantomData)
    }
}

impl<ID: Identity> settings::Resource for Layout<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(
            claim::Claim::new(settings::Routes::singleton::<ID>())
                .schedule(demands::Schedule::fixed::<1, 1>()),
        )
    }
}

impl Config {
    pub fn new(period: Positive, deadline: Positive) -> Result<Self, crate::ConfigError> {
        if period >= deadline {
            return Err(crate::ConfigError::WatchdogOrder { period, deadline });
        }
        Ok(Self { period, deadline })
    }

    pub const fn period(self) -> Positive {
        self.period
    }
}

/// Worker-local death timer refreshed only by its dispatched timer route.
/// It stays armed through shutdown and is disarmed by exact-root finalization.
#[pin_project::pin_project]
pub struct Watchdog<'d, ID: Identity> {
    #[pin]
    route: timer::Timer<'d, ID>,
    kernel: watchdog::Timer<'d>,
    period: Positive,
    next: Option<clock::Deadline<'d>>,
}

impl<'d, ID: Identity> Watchdog<'d, ID> {
    pub fn new(config: Config, driver: &mut driver::Local<'d>) -> Result<Self, creation::Error> {
        let period = config.period();
        let deadline = config.deadline;
        let now = driver.driver_ref().clock().now();
        let next = now
            .try_add(period)
            .map_err(crate::ConfigError::WatchdogRange)
            .map_err(creation::Error::Config)?;
        let route = timer::Timer::new(driver)?;
        let kernel = watchdog::Timer::try_new(deadline, driver.driver_ref())
            .map_err(creation::Error::Watchdog)?;
        Ok(Self {
            route,
            kernel,
            period,
            next: Some(next),
        })
    }
}

const _: () = {
    assert!(
        mem::size_of::<Watchdog<'_, KeyTag<0>>>()
            == mem::size_of::<(
                timer::Timer<'_, KeyTag<0>>,
                watchdog::Timer<'_>,
                Positive,
                Option<clock::Deadline<'_>>,
            )>()
    );
};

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
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = app.project();
        this.route.as_ref().cancel();
        *this.next = None;
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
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
        _: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let this = app.project();
        let Some(deadline) = this.next else {
            return ControlFlow::Break(());
        };
        let now = driver.context().driver_ref().clock().now();
        if this.route.as_ref().poll(now) == task::Poll::Ready(()) {
            this.kernel.refresh();
        } else if this.route.as_ref().is_armed() {
            return ControlFlow::Break(());
        }
        let next = now.clamp_add(*this.period);
        if next <= now {
            *this.next = None;
            return ControlFlow::Break(());
        }
        *deadline = next;
        this.route.as_ref().arm(next);
        ControlFlow::Break(())
    }
}
