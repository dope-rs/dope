use std::{iter, num};

use dope_core::driver::{
    self,
    route::{KeyTag, Operation, Tag, Target, indices::SlotIndex},
    schedule::app,
    settings::{self, Schedule, demands::slots},
};
use o3::base::{marker::ThreadBound, num::Epoch};
use o3::depot::capacity;

pub const ROUTE: u8 = 7;

pub trait Stamp {
    fn epoch(self) -> Epoch;
}

impl Stamp for num::NonZero<u64> {
    fn epoch(self) -> Epoch {
        Epoch::new(self, ThreadBound::NEW)
    }
}

pub trait Drain {
    fn drain_count(self) -> usize;
}

impl Drain for app::Work<'_, '_> {
    fn drain_count(self) -> usize {
        iter::from_fn(|| self.permit()).count()
    }
}

pub trait Targets<'d> {
    fn tuned_target<T: Tag>(self, slot: SlotIndex) -> Target<'d, T>;
    fn target(self) -> Operation<'d, KeyTag<ROUTE>>;
}

impl<'d> Targets<'d> for driver::Reference<'d> {
    fn tuned_target<T: Tag>(self, slot: SlotIndex) -> Target<'d, T> {
        self.targets::<T>().bind(slot, Epoch::INITIAL)
    }

    fn target(self) -> Operation<'d, KeyTag<ROUTE>> {
        self.tuned_target::<KeyTag<ROUTE>>(SlotIndex::ZERO)
            .dispatch()
    }
}

pub trait Configure {
    fn with_ready(self, slots: usize) -> Result<settings::Config, capacity::Error>;
}

impl Configure for settings::Config {
    fn with_ready(self, slots: usize) -> Result<settings::Config, capacity::Error> {
        let slots = slots::Slots::try_from(slots)?;
        let schedule = Schedule::new(slots, self.schedule().timers());
        Ok(self.set_schedule(schedule))
    }
}
