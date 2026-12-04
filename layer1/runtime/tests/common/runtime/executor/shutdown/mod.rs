//! Runtime shutdown integration coverage.

use dope_core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, marker, ops::ControlFlow, pin, rc::Rc, thread, time};

use dope_core::driver::{
    life::{self, finish},
    route::KeyTag,
    schedule,
    schedule::clock,
    settings,
};
use dope_core::executor;
use dope_runtime::shutdown;
use o3::base::cell::region;

pub mod budget;
pub mod roots;
pub mod timeouts;

type Flag = Rc<Cell<bool>>;

pub struct Count {
    pub stops: Rc<Cell<Option<usize>>>,
    pub ends: Rc<Cell<Option<usize>>>,
    pub root: Option<(Flag, Flag)>,
}

impl<'d> executor::raw::Layout<'d> for Count {
    type Scope = marker::PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

/// SAFETY: this owner only observes its own progress, shutdown, and finalization.
unsafe impl<'d> executor::raw::App<'d> for Count {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some((root, ordered)) = &app.root {
            ordered.set(ordered.get() && root.get());
        }
        ControlFlow::Continue(())
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        if let Some((root, ordered)) = &app.root {
            ordered.set(ordered.get() && root.get());
        }
        app.stops
            .set(app.stops.get().and_then(|stops| stops.checked_add(1)));
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        app.ends
            .set(app.ends.get().and_then(|ends| ends.checked_add(1)));
    }
}

pub struct Storm {
    pub calls: Rc<Cell<Option<usize>>>,
}

impl<'d> executor::raw::Layout<'d> for Storm {
    type Scope = Infallible;
    type ParkPlan = ();
}

unsafe impl<'d> executor::raw::App<'d> for Storm {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    /// # Safety
    /// The pinned Storm and prepared unit plan must belong to this installed
    /// root; the supplied park authority bounds that root's coordinator work.
    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Storm>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        while turn.next_step(driver.context()).is_some() {
            let this = app.as_mut().get_mut();
            this.calls
                .set(this.calls.get().and_then(|calls| calls.checked_add(1)));
        }
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let calls = &app.as_mut().get_mut().calls;
        calls.set(calls.get().map(|_| 0));
    }
}

#[pin_project::pin_project]
pub struct DrainProbe<'d> {
    pub begun: Flag,
    pub forced: Flag,
    pub remaining: usize,
    pub deadline: Option<clock::Deadline<'d>>,
    pub shutdown: Option<(shutdown::Trigger, time::Duration)>,
}

impl<'d> executor::raw::Layout<'d> for DrainProbe<'d> {
    type Scope = Infallible;
    type ParkPlan = ();
}

unsafe impl<'d> executor::raw::App<'d> for DrainProbe<'d> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = waits
            && !STOP
            && app.remaining != 0
        {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }
    /// # Safety
    /// The pinned probe and prepared unit plan must belong to this installed
    /// root; shutdown progress consumes only its supplied park authority.
    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = app.as_mut().project();
        if let Some((trigger, uptime)) = this.shutdown.take() {
            thread::sleep(uptime);
            assert!(trigger.fire().is_ok(), "shutdown notification");
        }
        if this.begun.get() && turn.next_step(driver.context()).is_some() {
            *this.remaining = this.remaining.saturating_sub(1);
        }
    }
}

// SAFETY: the probe has no routed owners; drain changes only its progress flags.
unsafe impl<'d> executor::raw::Drain<'d> for DrainProbe<'d> {
    fn begin(
        self: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        self.project().begun.set(true);
    }

    fn progress(
        self: pin::Pin<&Self>,
        _: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if self.remaining != 0 {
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
        self: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = self.project();
        this.forced.set(true);
        *this.remaining = 0;
    }
}
