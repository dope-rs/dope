use dope_core::dope_sys::io::reactor::event;
use std::{cell, mem, ops, time};

use dope_core::{
    Backend, Errno,
    dope_sys::kernel,
    platform::affinity::{self, Cpu},
};
use dope_runtime::process::watch;
use o3::{base::time::Positive, depot::array::init};

pub struct Report(pub Option<crate::common::Reported>);

impl event::Report for Report {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        self.0.get_or_insert(event);
    }
}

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

    pub fn try_term() -> Result<(), Errno> {
        // SAFETY: the isolated test process owns its installed SIGTERM receiver.
        let result = unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
        // SAFETY: kill returns zero or -1 with errno on this thread.
        unsafe { kernel::raw::Status::new(result).try_zero::<Backend, Errno>() }
    }
}

impl watch::Notify for Watch {
    type Error = Error;
    type Heartbeat = Self;

    fn ready(self) -> Result<Self, Error> {
        if !self.heartbeat {
            Self::try_term().map_err(Error::Signal)?;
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
            Self::try_term().map_err(Error::Signal)?;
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

pub trait Cpus: Sized {
    fn try_current() -> Result<Self, Error>;
}

impl<const N: usize> Cpus for [Cpu; N] {
    fn try_current() -> Result<Self, Error> {
        let mut cpus = Cpu::current().map_err(Error::Discovery)?;
        let actual = cpus.len();
        let mut output = mem::MaybeUninit::uninit();
        let mut guard = init::Guard::<_, N>::new(&mut output);
        loop {
            let vacant = match guard.next() {
                ops::ControlFlow::Break(full) => return Ok(full.into_array()),
                ops::ControlFlow::Continue(vacant) => vacant,
            };
            let cpu = cpus.next().ok_or(Error::Count {
                actual,
                required: N,
            })?;
            guard = vacant.insert(cpu);
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Discovery(affinity::Error),
    Count { actual: usize, required: usize },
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
