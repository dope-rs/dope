//! Worker execution and process-watch failures.
use std::{convert::Infallible, num::NonZeroUsize};

use dope_core::{
    Backend,
    dope_sys::{io::socket::record, thread::signal},
    executor::drive::clock,
    platform::{affinity, thread},
};
use o3::alloc;

use crate::process::failure::bus;

/// One process-control failure observed before worker return completes.
#[derive(Debug)]
pub enum Cause<S, I = Infallible> {
    Replica {
        cpu: affinity::Cpu,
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
        cpu: affinity::Cpu,
        source: record::Error,
    },
    BusRead {
        cpu: affinity::Cpu,
        source: bus::Read,
    },
    StartupEvent(bus::Startup),
    RuntimeEvent {
        cpu: affinity::Cpu,
        event: bus::Event,
    },
    Drain(bus::Drain),
    ShutdownEvent(bus::Shutdown),
    WorkerFailed {
        cpu: affinity::Cpu,
    },
    WorkerSpawn {
        cpu: affinity::Cpu,
        source: thread::Error,
    },
    Poll(dope_core::Errno),
    TerminationWait(dope_core::Errno),
    HeartbeatDeadline(clock::Range),
    WatchReady(S),
    WatchPulse(S),
    WatchDrain(S),
}

impl<S, I> Cause<S, I> {
    pub(in crate::process) fn received(
        result: Result<bus::Event, bus::Read>,
        cpu: affinity::Cpu,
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
pub enum Worker<W> {
    Failed {
        cpu: affinity::Cpu,
        handoff: Option<bus::Read>,
    },
    Affinity {
        cpu: affinity::Cpu,
        source: affinity::Error,
        bus: bus::Report,
        handoff: Option<bus::Read>,
    },
    Entry {
        cpu: affinity::Cpu,
        source: W,
        bus: bus::Report,
        handoff: Option<bus::Read>,
    },
    Bus {
        cpu: affinity::Cpu,
        source: Bus,
    },
}

/// Every exact failure observed during one process run.
#[derive(Debug)]
pub enum Fault<S, W, I = Infallible> {
    Control(Cause<S, I>),
    Stop(dope_core::Errno),
    Release(signal::Release<Backend>),
    Worker(Worker<W>),
}

/// Affine owner of all failures from one completed process run.
#[must_use = "every process failure must be consumed"]
#[derive(Debug)]
pub struct Error<S, W, I = Infallible> {
    control: Option<Cause<S, I>>,
    stop: Option<dope_core::Errno>,
    release: Option<signal::Release<Backend>>,
    workers: Vec<Worker<W>>,
}

impl<S, W, I> Error<S, W, I> {
    pub(in crate::process) fn failed(
        control: Cause<S, I>,
        stop: Option<dope_core::Errno>,
        workers: Vec<Worker<W>>,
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
        workers: Vec<Worker<W>>,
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

    pub fn faults(self) -> impl Iterator<Item = Fault<S, W, I>> {
        self.control
            .into_iter()
            .map(Fault::Control)
            .chain(self.stop.into_iter().map(Fault::Stop))
            .chain(self.workers.into_iter().map(Fault::Worker))
            .chain(self.release.into_iter().map(Fault::Release))
    }
}

impl<S, W, I> From<Cause<S, I>> for Error<S, W, I> {
    fn from(cause: Cause<S, I>) -> Self {
        Self::failed(cause, None, Vec::new())
    }
}

impl<S, I> From<alloc::Error> for Cause<S, I> {
    fn from(error: alloc::Error) -> Self {
        Self::Allocation(error)
    }
}

impl<S, W, I> From<signal::Error<Backend, Error<S, W, I>>> for Error<S, W, I> {
    fn from(error: signal::Error<Backend, Error<S, W, I>>) -> Self {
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
