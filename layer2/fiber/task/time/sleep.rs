use std::{mem, task, time};

use crate::{
    driver::schedule::clock::{self, timer, timer::delay::Error},
    task::{Fiber, context},
};

pub trait TimerExt<'d> {
    fn sleep(&self, duration: time::Duration) -> Result<Sleep<'d>, Error>;
}

impl<'d> TimerExt<'d> for timer::Timer<'d> {
    fn sleep(&self, duration: time::Duration) -> Result<Sleep<'d>, Error> {
        Sleep::new(*self, duration)
    }
}

#[must_use = "a fiber does nothing unless it is driven"]
pub struct Sleep<'d, T = time::Duration> {
    alarm: timer::Alarm<'d>,
    start: T,
}

impl<'d> Sleep<'d> {
    pub fn new(timer: timer::Timer<'d>, duration: time::Duration) -> Result<Self, Error> {
        Ok(Self {
            alarm: timer.try_delay(duration)?,
            start: duration,
        })
    }

    pub fn until(
        timer: timer::Timer<'d>,
        deadline: clock::Deadline<'d>,
    ) -> Result<Sleep<'d, clock::Deadline<'d>>, Error> {
        Ok(Sleep {
            alarm: timer.try_alarm()?,
            start: deadline,
        })
    }
}

impl<'d, T: timer::Start<'d>> Sleep<'d, T> {
    /// Polls one admitted transition; its owner ends polling on Ready.
    pub fn poll_sleep(&mut self, context: &mut context::Context<'_, 'd>) -> task::Poll<()> {
        let now = context.driver().driver_ref().clock().now();
        self.alarm
            .poll_start(&self.start, now, context.completion())
    }
}

impl<'d, T: timer::Start<'d>> Fiber<'d> for Sleep<'d, T> {
    type Output = ();

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<()> {
        let (this, context) = call.into_parts();
        this.get_mut().poll_sleep(context)
    }
}

const _: () = assert!(mem::size_of::<Sleep<'static>>() == 4 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Error>() == 3 * mem::size_of::<usize>());
const _: () =
    assert!(mem::size_of::<Result<Sleep<'static>, Error>>() == 4 * mem::size_of::<usize>());
const _: () = {
    assert!(
        mem::size_of::<Sleep<'static, clock::Deadline<'static>>>() == 4 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Result<Sleep<'static, clock::Deadline<'static>>, Error>>()
            == 4 * mem::size_of::<usize>()
    );
};
