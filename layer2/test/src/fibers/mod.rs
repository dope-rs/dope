use dope_core::dope_sys::io::reactor::event::Report;
use std::time::Duration;

use dope_core::driver::{
    Reference,
    route::{KeyTag, indices::SlotIndex},
    schedule::ready,
};
use o3::base::num::Epoch;

use dope_core::executor::{
    self, drive, session,
    task::{Fiber, time::sleep},
};

use crate::harness::{GUARD, signals::Progress};

mod counted;
mod delay;
mod once;
mod reach;
mod sealed;
mod until;
mod within;
mod r#yield;
pub use counted::Counted;
use delay::Delay;
use once::Once;
pub use reach::Reach;
use until::Until;
pub use within::Within;
pub use r#yield::Yield;

enum Wait {
    Reached,
    Deadline,
}

#[derive(Debug)]
pub enum Run {
    Drive(drive::Error),
    Timer(sleep::Error),
    Deadline,
}

pub struct Harness {
    guard: Duration,
}
pub const TEST: Harness = Harness::new(GUARD);

impl Harness {
    pub const fn new(guard: Duration) -> Self {
        Self { guard }
    }

    pub fn try_root(driver: Reference<'_>) -> Result<ready::Slot<'_, KeyTag<0>>, ready::Capacity> {
        let root = driver.targets().bind(SlotIndex::ZERO, Epoch::INITIAL);
        driver.ready().make_slot(root.dispatch())
    }

    pub fn within<'d, F: Fiber<'d>>(&self, fiber: F) -> Within<'d, F> {
        Within::new(fiber, self.guard)
    }

    pub fn poll_once<'d, F: Fiber<'d>>(
        &self,
        fiber: F,
    ) -> impl Fiber<'d, Output = Option<F::Output>> {
        Once::new(fiber)
    }

    pub fn try_run<'d, F: Fiber<'d>>(
        &self,
        app: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = crate::Reported>,
            impl executor::Startup,
        >,
        fiber: F,
    ) -> Result<F::Output, Run> {
        app.drive((), self.within(fiber))
            .map_err(Run::Drive)?
            .map_err(Run::Timer)?
            .ok_or(Run::Deadline)
    }

    pub fn try_wait<'d, G: Progress + ?Sized>(
        &self,
        app: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = crate::Reported>,
            impl executor::Startup,
        >,
        gate: &G,
        want: u32,
    ) -> Result<(), Run> {
        match app.drive((), Until::new(gate, want, self.guard)) {
            Err(error) => Err(Run::Drive(error)),
            Ok(Err(error)) => Err(Run::Timer(error)),
            Ok(Ok(Wait::Deadline)) => Err(Run::Deadline),
            Ok(Ok(Wait::Reached)) => Ok(()),
        }
    }

    pub fn try_pause<'d>(
        &self,
        app: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = crate::Reported>,
            impl executor::Startup,
        >,
        duration: Duration,
    ) -> Result<(), Run> {
        app.drive((), Delay::new(duration))
            .map_err(Run::Drive)?
            .map_err(Run::Timer)
    }
}
