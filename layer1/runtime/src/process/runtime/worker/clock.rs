use dope_core::executor::drive::clock;
use std::{mem, time};

use o3::base::time::Positive;

use crate::process::{
    failure::{config, execute},
    watch,
};

pub(in crate::process) struct Clock<H> {
    heartbeat: H,
    period: Positive,
    next: time::Instant,
}

impl<H> Clock<H> {
    pub(in crate::process) fn new<S, F>(beat: H) -> Result<Self, execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        let period = beat.period();
        let now = time::Instant::now();
        let next = clock::Range::try_add(now, period.get())
            .map_err(config::Error::HeartbeatDeadline)
            .map_err(execute::Cause::Config)?;
        Ok(Self {
            heartbeat: beat,
            period,
            next,
        })
    }

    pub(super) fn timeout(&self) -> i32 {
        let left = self.next.saturating_duration_since(time::Instant::now());
        let whole = left.as_millis();
        let partial = u128::from(!left.subsec_nanos().is_multiple_of(1_000_000));
        (whole + partial).min(i32::MAX as u128) as i32
    }

    pub(super) fn idle<S, F>(&mut self) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        if time::Instant::now() >= self.next {
            self.pulse(time::Instant::now())?;
        }
        Ok(())
    }

    pub(in crate::process) fn draining<S, F>(&self) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        self.heartbeat
            .draining()
            .map_err(execute::Cause::WatchDrain)
    }

    fn pulse<S, F>(&mut self, now: time::Instant) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        let deadline = clock::Range::try_add(now, self.period.get())
            .map_err(config::Error::HeartbeatDeadline)
            .map_err(execute::Cause::Config)?;
        self.heartbeat.pulse().map_err(execute::Cause::WatchPulse)?;
        self.next = deadline;
        Ok(())
    }
}

const _: () = {
    assert!(
        mem::size_of::<Clock<()>>()
            == mem::size_of::<time::Duration>() + mem::size_of::<time::Instant>()
    );
};
