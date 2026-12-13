use std::{cell, ops, time};

use dope_core::Errno;
use dope_runtime::process::watch;
use dope_test::harness::scenario::Signal;
use o3::base::time::Positive;

pub struct Watch {
    heartbeat: bool,
    pulsed: cell::Cell<bool>,
}

impl Watch {
    pub fn new(pulse: bool) -> Self {
        Self {
            heartbeat: pulse,
            pulsed: cell::Cell::new(false),
        }
    }
}

impl watch::Notify for Watch {
    type Error = Error;
    type Heartbeat = Self;

    fn ready(self) -> Result<Self, Error> {
        if !self.heartbeat {
            Signal::Terminate.try_send().map_err(Error::Signal)?;
        }
        Ok(self)
    }
}

impl watch::Heartbeat<Error> for Watch {
    fn period(&self) -> Positive {
        let fast = Positive::try_new(time::Duration::from_nanos(1));
        match (self.heartbeat, fast) {
            (true, Ok(period)) => period,
            _ => Positive::from_secs::<1>(),
        }
    }

    fn pulse(&self) -> Result<(), Error> {
        if self.heartbeat && !self.pulsed.replace(true) {
            Signal::Terminate.try_send().map_err(Error::Signal)?;
        }
        Ok(())
    }

    fn draining(&self) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Cancellation {
    BeforeInstall,
    AfterInstall,
    ObserverFailure,
}

pub struct ClosedWatch;

impl watch::Notify for ClosedWatch {
    type Error = Error;
    type Heartbeat = Watch;

    fn ready(self) -> Result<Self::Heartbeat, Self::Error> {
        Err(Error::Ready)
    }
}

#[derive(Debug)]
pub enum Error {
    Ready,
    Signal(Errno),
}

pub struct Resources {
    pub values: ops::Range<usize>,
    pub declared: usize,
}

impl Iterator for Resources {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        self.values.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.declared, Some(self.declared))
    }
}

impl ExactSizeIterator for Resources {}

pub struct Input<'a>(pub &'a mut Option<usize>);

impl Drop for Input<'_> {
    fn drop(&mut self) {
        *self.0 = self.0.and_then(|drops| drops.checked_add(1));
    }
}
