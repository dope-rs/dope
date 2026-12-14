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
    },
    executor,
};
use o3::base::time::Positive;
use std::{cell::Cell, convert::Infallible, mem, ops::ControlFlow, pin};

#[derive(Clone, Copy)]
pub struct Config {
    period: Positive,
    deadline: Positive,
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
    next: Cell<Option<clock::Deadline<'d>>>,
}

impl<'d, ID: Identity> Watchdog<'d, ID> {
    pub fn new(config: Config, driver: &mut driver::Local<'d>) -> Result<Self, creation::Error> {
        let period = config.period();
        let deadline = config.deadline;
        let owner = driver.driver_ref();
        let now = owner.clock().now();
        let next = now
            .try_add(period)
            .map_err(crate::ConfigError::WatchdogRange)
            .map_err(creation::Error::Config)?;
        let route = timer::Timer::new(owner)?;
        let kernel =
            watchdog::Timer::try_new(deadline, owner).map_err(creation::Error::Watchdog)?;
        Ok(Self {
            route,
            kernel,
            period,
            next: Cell::new(Some(next)),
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

impl<'d, ID: Identity> executor::Observer<'d> for Watchdog<'d, ID> {
    type Scope = Infallible;

    const WAKE: Option<route::Id> = Some(ID::ID);
    const WATCHDOG: bool = true;

    fn installed(app: executor::Stage<'_, 'd, Self, true>) {
        let app = app.inspect();
        if let Some(deadline) = app.next.get() {
            app.route.arm(deadline);
        }
    }

    fn stopping(
        app: pin::Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        app.route.cancel();
        app.next.set(None);
    }

    fn finished(
        app: pin::Pin<&mut Self>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        if let Err(cause) = app.project().kernel.try_disarm(finish) {
            finish.fail_disarm(cause);
        }
    }

    fn waiting<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state
            && let Some(deadline) = app.next.get()
        {
            waits.until(deadline);
        }
        ControlFlow::Continue(())
    }

    fn activated(
        app: pin::Pin<&Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()> {
        if app.next.get().is_none() {
            return ControlFlow::Break(());
        }
        let now = turn.clock().now();
        if app.route.poll(now).is_pending() {
            return ControlFlow::Break(());
        }
        if app.kernel.try_refresh(driver, target).is_err() {
            app.next.set(None);
            return ControlFlow::Break(());
        }
        let next = now.clamp_add(app.period);
        if next <= now {
            app.next.set(None);
            return ControlFlow::Break(());
        }
        app.next.set(Some(next));
        app.route.arm(next);
        ControlFlow::Break(())
    }
}
