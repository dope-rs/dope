use std::{task::Poll, time::Duration};

use dope_core::{
    driver::{
        Reference,
        schedule::{
            clock::timer::{self, delay::Error},
            ready::wake::Address,
        },
    },
    executor::root,
};

pub(in crate::turn) struct Delay<'d> {
    duration: Option<Duration>,
    timer: Option<timer::Alarm<'d>>,
}

impl<'d> Delay<'d> {
    pub(in crate::turn) const fn new(duration: Duration) -> Self {
        Self {
            duration: Some(duration),
            timer: None,
        }
    }

    pub(in crate::turn) fn poll(
        &mut self,
        driver: Reference<'d>,
        wake: Address<'d>,
    ) -> Poll<Result<(), Error>> {
        let Some(duration) = self.duration else {
            return Poll::Pending;
        };
        let timer = match &mut self.timer {
            Some(timer) => timer,
            None => self.timer.insert(driver.timer().try_delay(duration)?),
        };
        let polled = timer.poll_start(&duration, driver.clock().now(), wake);
        if polled.is_ready() {
            self.duration = None;
            self.timer = None;
        }
        polled.map(Ok)
    }
}

impl<'d> root::Root<'d> for Delay<'d> {
    const ADMITTED: bool = true;
    type Output = Result<(), Error>;
    fn poll(call: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, target, _, driver) = call.into_parts();
        this.get_mut().poll(driver.driver_ref(), target.into())
    }
}
