//! Runtime shutdown integration coverage.

use dope_core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin, thread, time};

use dope_core::driver::{
    life::{self, finish},
    route::KeyTag,
    schedule,
    schedule::clock,
    settings,
};
use dope_core::{
    control,
    executor::{self, drain, session::Permit},
};
use dope_runtime::shutdown;
use o3::base::cell::region;

pub mod budget;
pub mod roots;
pub mod timeouts;

#[derive(Default)]
pub struct Count<'a> {
    pub stops: Cell<usize>,
    pub ends: Cell<usize>,
    pub root: Option<&'a Cell<bool>>,
}

impl Count<'_> {
    pub fn assert_once(&self) {
        assert_eq!((self.stops.get(), self.ends.get()), (1, 1));
    }

    fn check_drop(&self) {
        if let Some(root) = self.root {
            assert!(root.get(), "progress and shutdown follow root drop");
        }
    }
}

impl<'d> executor::Observer<'d> for &Count<'_> {
    type Scope = Infallible;
    const CLAIM: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();

    fn waiting<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        app.check_drop();
        ControlFlow::Continue(())
    }

    fn stopping(
        app: pin::Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        app.check_drop();
        app.stops.set(app.stops.get() + 1);
    }

    fn finished(
        app: pin::Pin<&mut Self>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        app.ends.set(app.ends.get() + 1);
    }
}

pub struct Storm<'a>(pub &'a Cell<usize>);

impl<'d> executor::Observer<'d> for Storm<'_> {
    type Scope = Infallible;
    const COORDS: usize = 1;
    const PARK: bool = true;

    fn parked<'i>(
        app: pin::Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        while turn.next_step(driver.context()).is_some() {
            app.0.set(app.0.get() + 1);
        }
    }

    fn stopping(
        app: pin::Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        app.0.set(0);
    }
}

pub struct DrainProbe<'a, 'd> {
    pub begun: &'a Cell<bool>,
    pub forced: &'a Cell<bool>,
    pub remaining: Cell<usize>,
    pub deadline: Option<clock::Deadline<'d>>,
    pub shutdown: Cell<Option<(shutdown::Trigger, time::Duration)>>,
}

impl<'d> executor::Observer<'d> for DrainProbe<'_, 'd> {
    type Scope = Infallible;
    const COORDS: usize = 1;
    const PARK: bool = true;

    fn waiting<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = waits
            && !STOP
            && app.remaining.get() != 0
        {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }

    fn parked<'i>(
        this: pin::Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if let Some((trigger, uptime)) = this.shutdown.take() {
            thread::sleep(uptime);
            assert!(trigger.fire().is_ok(), "shutdown notification");
        }
        if this.begun.get() && turn.next_step(driver.context()).is_some() {
            this.remaining.set(this.remaining.get().saturating_sub(1));
        }
    }
}

impl<'d> drain::Drain<'d> for DrainProbe<'_, 'd> {
    fn begin(
        this: control::Installed<'_, 'd, Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        this.inspect().begun.set(true);
    }

    fn progress(
        self: pin::Pin<&Self>,
        _: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if self.remaining.get() != 0 {
            match &self.deadline {
                None => return ControlFlow::Break(()),
                Some(deadline) => {
                    if let Some(waits) = state {
                        waits.until(*deadline);
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn force(
        this: control::Installed<'_, 'd, Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = this.inspect();
        this.forced.set(true);
        this.remaining.set(0);
    }
}
