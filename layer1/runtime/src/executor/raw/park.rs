use std::mem;

use dope_core::driver::{
    self,
    schedule::{self, clock},
};
use crate::{control, executor};

/// Pre-park authority for one exact retained root and scheduler turn.
#[must_use]
pub struct Park<'driver, 'turn, 'd> {
    drive: executor::raw::Drive<'driver, 'turn, 'd>,
}

impl<'driver, 'turn, 'd> Park<'driver, 'turn, 'd> {
    pub(crate) const fn new(
        turn: schedule::Turn<'turn, 'd>,
        driver: driver::Context<'driver, 'd>,
    ) -> Self {
        Self {
            drive: executor::raw::Drive { turn, driver },
        }
    }

    pub fn reborrow(&mut self) -> Park<'_, '_, 'd> {
        Park {
            drive: self.drive.reborrow(),
        }
    }

    pub fn into_parts(self) -> (schedule::Turn<'turn, 'd>, driver::Context<'driver, 'd>) {
        let executor::raw::Drive { turn, driver } = self.drive;
        (turn, driver)
    }

    pub fn into_driver(self) -> driver::Context<'driver, 'd> {
        self.drive.driver
    }

    pub fn app_cursor<const N: usize>(
        &self,
        cursor: &mut executor::raw::Cursor<N>,
    ) -> executor::raw::Cursor<N> {
        cursor.start(self.drive.turn.app().remaining())
    }

    pub fn maint_cursor<const N: usize>(
        &self,
        cursor: &mut executor::raw::Cursor<N>,
    ) -> executor::raw::Cursor<N> {
        cursor.start(self.drive.turn.maint().remaining())
    }

    pub fn coord_cursor<const N: usize>(
        &self,
        cursor: &mut executor::raw::Cursor<N>,
    ) -> executor::raw::Cursor<N> {
        cursor.start(self.drive.turn.coord().remaining())
    }

    pub fn coord_left(&self) -> usize {
        self.drive.turn.coord().remaining()
    }

    #[must_use]
    pub fn share<const N: usize>(
        &self,
        ranks: [usize; 3],
        weights: [usize; 2],
    ) -> impl Sized + 'turn + use<'turn, 'd, N> {
        self.drive.turn.share::<N>(ranks, weights)
    }

    #[must_use]
    pub fn share_coord<const N: usize>(
        &self,
        rank: usize,
        weights: [usize; 2],
    ) -> impl Sized + 'turn + use<'turn, 'd, N> {
        self.drive.turn.coord().share::<N>(rank, weights)
    }

    /// Monotonic time captured once at the beginning of this driver turn.
    pub fn now(&mut self) -> clock::Moment<'d> {
        self.drive.driver.reborrow().driver_ref().clock().now()
    }

    /// Admits one step whose clock and region authorities share this borrow.
    pub fn next_step(&mut self) -> Option<control::Step<'_, 'd>> {
        self.drive.turn.reborrow().coord().take()?;
        let driver = self.drive.driver.reborrow();
        Some(control::Step::new(driver))
    }
}

const fn assert_layout() {
    type Turn<'a> = Park<'a, 'a, 'a>;

    assert!(mem::size_of::<Turn<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Turn<'static>>() == mem::align_of::<usize>());
}

const _: () = assert_layout();
