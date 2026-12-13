//! Worker execution and process-watch failures.
use std::{convert::Infallible, num::NonZeroUsize};

use dope_core::{
    Backend,
    dope_sys::{
        io::socket::record,
        thread::{self, affinity, signal},
    },
    executor::drive::clock,
    platform::affinity::Cpu,
};
use o3::alloc;

use crate::process::failure::bus;

/// One process-control failure observed before worker return completes.
#[derive(Debug)]
pub enum Cause<S, I = Infallible, C = Cpu> {
    Replica {
        cpu: C,
        cause: I,
    },
    ResourceCount {
        actual: usize,
        required: NonZeroUsize,
    },
    ResourceIterator {
        yielded: usize,
        required: NonZeroUsize,
    },
    Allocation(alloc::Error),
    Signal(signal::Acquire),
    Entropy(dope_core::Errno),
    WorkerBus {
        cpu: C,
        source: record::Error,
    },
    BusRead {
        cpu: C,
        source: bus::Read,
    },
    StartupEvent(bus::Startup<C>),
    RuntimeEvent {
        cpu: C,
        event: bus::Event,
    },
    Drain(bus::Drain<C>),
    ShutdownEvent(bus::Shutdown<C>),
    WorkerFailed {
        cpu: C,
    },
    WorkerSpawn {
        cpu: C,
        source: thread::Error,
    },
    Poll(dope_core::Errno),
    TerminationWait(dope_core::Errno),
    HeartbeatDeadline(clock::Range),
    WatchReady(S),
    WatchPulse(S),
    WatchDrain(S),
}

impl<S, I, C: Copy> Cause<S, I, C> {
    pub(in crate::process) fn received(
        result: Result<bus::Event, bus::Read>,
        cpu: C,
    ) -> Result<bus::Event, Self> {
        match result {
            Ok(bus::Event::Failed) => Err(Self::WorkerFailed { cpu }),
            Ok(event) => Ok(event),
            Err(source) => Err(Self::BusRead { cpu, source }),
        }
    }
}

/// Exact bus failure observed while terminating one worker.
#[derive(Debug)]
pub enum Bus {
    Write {
        source: bus::Fault,
        handoff: Option<bus::Read>,
    },
    Read(bus::Read),
}

/// Exact terminal failure produced by one returned worker.
#[derive(Debug)]
pub enum Worker<W, C = Cpu> {
    Failed {
        cpu: C,
        handoff: Option<bus::Read>,
    },
    Affinity {
        cpu: C,
        source: affinity::Error,
        bus: bus::Report,
        handoff: Option<bus::Read>,
    },
    Entry {
        cpu: C,
        source: W,
        bus: bus::Report,
        handoff: Option<bus::Read>,
    },
    Bus {
        cpu: C,
        source: Bus,
    },
}

/// Every exact failure observed during one process run.
#[derive(Debug)]
pub enum Fault<S, W, I = Infallible, C = Cpu> {
    Control(Cause<S, I, C>),
    Stop(dope_core::Errno),
    Release(signal::Release<Backend>),
    Worker(Worker<W, C>),
}

/// Affine owner of all failures from one completed process run.
#[must_use = "every process failure must be consumed"]
#[derive(Debug)]
pub struct Error<S, W, I = Infallible, C = Cpu> {
    control: Option<Cause<S, I, C>>,
    stop: Option<dope_core::Errno>,
    release: Option<signal::Release<Backend>>,
    workers: Vec<Worker<W, C>>,
}

impl<S, W, I, C> Error<S, W, I, C> {
    pub(in crate::process) fn failed(
        control: Cause<S, I, C>,
        stop: Option<dope_core::Errno>,
        workers: Vec<Worker<W, C>>,
    ) -> Self {
        Self {
            control: Some(control),
            stop,
            release: None,
            workers,
        }
    }

    pub(in crate::process) fn finish(
        stop: Option<dope_core::Errno>,
        workers: Vec<Worker<W, C>>,
    ) -> Result<(), Self> {
        if stop.is_none() && workers.is_empty() {
            return Ok(());
        }
        Err(Self {
            control: None,
            stop,
            release: None,
            workers,
        })
    }

    pub fn faults(self) -> impl Iterator<Item = Fault<S, W, I, C>> {
        self.control
            .into_iter()
            .map(Fault::Control)
            .chain(self.stop.into_iter().map(Fault::Stop))
            .chain(self.workers.into_iter().map(Fault::Worker))
            .chain(self.release.into_iter().map(Fault::Release))
    }
}

impl<S, W, I, C> From<Cause<S, I, C>> for Error<S, W, I, C> {
    fn from(cause: Cause<S, I, C>) -> Self {
        Self::failed(cause, None, Vec::new())
    }
}

impl<S, I, C> From<alloc::Error> for Cause<S, I, C> {
    fn from(error: alloc::Error) -> Self {
        Self::Allocation(error)
    }
}

impl<S, W, I, C> From<signal::Error<Backend, Error<S, W, I, C>>> for Error<S, W, I, C> {
    fn from(error: signal::Error<Backend, Error<S, W, I, C>>) -> Self {
        match error {
            signal::Error::Acquire(error) => Self::failed(Cause::Signal(error), None, Vec::new()),
            signal::Error::AcquireRelease { acquire, release } => {
                let mut error = Self::failed(Cause::Signal(acquire), None, Vec::new());
                error.release = Some(release);
                error
            }
            signal::Error::Run(error) => error,
            signal::Error::Release { run, cause } => {
                let mut error = run.unwrap_or(Self {
                    control: None,
                    stop: None,
                    release: None,
                    workers: Vec::new(),
                });
                error.release = Some(cause);
                error
            }
        }
    }
}
