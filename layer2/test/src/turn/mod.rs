use std::time::Duration;

use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        Reference,
        route::{KeyTag, indices::SlotIndex},
        schedule::{clock::timer::delay::Error, ready},
    },
    executor::{self, drive, root::Runner as _, session},
};
use o3::base::num::Epoch;

use crate::harness::{GUARD, signals::Progress};

mod delay;
mod reach;
pub mod replay;
mod step;
mod until;
use delay::Delay;
pub use reach::Reach;
pub use step::Step;
use until::Until;

enum Wait {
    Reached,
    Deadline,
}

#[derive(Debug)]
pub enum Run {
    Drive(drive::Error),
    Timer(Error),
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

    pub const fn guard(&self) -> Duration {
        self.guard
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
        match app.run_turns((), Until::new(gate, want, self.guard)) {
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
        app.run_turns((), Delay::new(duration))
            .map_err(Run::Drive)?
            .map_err(Run::Timer)
    }
}
