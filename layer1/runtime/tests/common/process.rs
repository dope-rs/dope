use dope_core::executor::Build as _;
use std::{cell, convert::Infallible, mem, ops};

use dope_core::{
    Backend, Errno,
    dope_sys::kernel,
    platform::{affinity, affinity::Cpu},
};
use dope_runtime::process::{
    self,
    failure::{bus, execute},
    watch,
};
use dope_test::alloc::Tracker;
use o3::{alloc, base::time::Positive, depot::array::init};

use crate::common::{
    runtime::topology::PROFILE_CONFIG,
    scenario::{app::Empty, rt::Configured},
};

pub fn repeated_install() {
    let cpus = <[Cpu; 1]>::try_current().expect("one available worker CPU");
    for heartbeat in [false, true] {
        let runtime = process::Process::pinned(cpus).expect("one process worker");
        let result = runtime.watch_gated(
            [()],
            |(), context, gate| {
                Ok::<_, Infallible>(worker(context, |_, _, core| {
                    for _ in 0..3 {
                        core.with_app(Empty {}, |_| ())
                            .expect("repeated installation");
                    }
                    let result = core.with_app(Empty {}, |app| {
                        let drain = gate.open().expect("worker gate");
                        let request = app.run().expect("worker shutdown");
                        drain.finish().expect("worker drain");
                        request
                    });
                    result
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("worker session");
                    result.ok().expect("validated session")
                }))
            },
            Watch::new(heartbeat),
        );
        assert!(
            result.is_ok(),
            "process installation, heartbeat {heartbeat}: {result:?}"
        );
    }
}

pub fn workers_shutdown() {
    let cpus = <[Cpu; 2]>::try_current().expect("two available worker CPUs");
    let runtime = process::Process::pinned(cpus).expect("two process workers");
    let result = runtime.watch_gated(
        [(); 2],
        |(), context, gate| {
            Ok::<_, Infallible>(worker(context, |_, _, core| {
                let result = core.with_app(Empty {}, |app| {
                    let drain = gate.open().expect("worker gate");
                    let request = app.run().expect("worker shutdown");
                    drain.finish().expect("worker drain");
                    request
                });
                result
                    .as_ref()
                    .map_err(|error| error.cause())
                    .expect("worker session");
                result.ok().expect("validated session")
            }))
        },
        Watch::new(false),
    );
    assert!(result.is_ok(), "process workers shutdown: {result:?}");
}

struct Report(Option<dope_core::io::Reclaimed>);

impl dope_core::io::Report for Report {
    fn report(&mut self, event: dope_core::io::Reclaimed) {
        self.0.get_or_insert(event);
    }
}

fn worker<'run, R>(
    context: process::Context<'run>,
    run: impl for<'env, 'life, 'p, 'd> FnOnce(
        (),
        dope_core::driver::storage::Loan<'life, 'p, 'd, ()>,
        &mut dope_core::driver::life::Core<'env, 'd, process::Shutdown<'run>, Report>,
    ) -> R,
) -> R {
    let executor = Configured::quic::<2, 8>()
        .try_source(context)
        .map_err(|error| format!("{:?}", error.kind()))
        .expect("worker executor");
    let mut reported = Report(None);
    let request = {
        let generation = executor;
        let result = generation.run((), (), run, &mut reported);
        result
            .as_ref()
            .map_err(|error| error.cause())
            .expect("worker teardown");
        result.ok().expect("validated teardown")
    };
    assert!(reported.0.is_none(), "native reclamation: {:?}", reported.0);
    request
}

struct Watch {
    heartbeat: bool,
    pulsed: cell::Cell<bool>,
}

impl Watch {
    fn new(heartbeat: bool) -> Self {
        Self {
            heartbeat,
            pulsed: cell::Cell::new(false),
        }
    }
}

impl watch::Notify for Watch {
    type Error = Error;
    type Heartbeat = Self;

    fn ready(self) -> Result<Self, Error> {
        if !self.heartbeat {
            try_terminate().map_err(Error::Signal)?;
        }
        Ok(self)
    }
}

impl watch::Heartbeat<Error> for Watch {
    fn period(&self) -> Positive {
        if self.heartbeat {
            Positive::from_nanos::<1>()
        } else {
            Positive::from_secs::<1>()
        }
    }

    fn pulse(&self) -> Result<(), Error> {
        if self.heartbeat && !self.pulsed.replace(true) {
            try_terminate().map_err(Error::Signal)?;
        }
        Ok(())
    }

    fn draining(&self) -> Result<(), Error> {
        Ok(())
    }
}

pub fn terminal_failure() {
    let cpus = <[Cpu; 2]>::try_current().expect("two available worker CPUs");
    let failed = cpus[0];
    for signal in [false, true] {
        let runtime = process::Process::pinned(cpus).expect("two process workers");
        let error = runtime
            .run(cpus, |cpu, context| {
                assert_eq!(context.cpu(), cpu);
                let terminal = context.terminal();
                if signal && cpu == failed {
                    try_terminate().expect("pre-install termination");
                }
                worker(context, |_, _, core| {
                    let result = core.with_app(Empty {}, |app| {
                        if cpu == failed {
                            let error = terminal.fail();
                            let request = app.run().expect("worker shutdown");
                            if signal {
                                assert!(matches!(error, Ok(bus::Event::Failed)));
                                Ok(request)
                            } else {
                                Err(error)
                            }
                        } else {
                            Ok(app.run().expect("companion shutdown"))
                        }
                    });
                    result
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("worker session");
                    result.ok().expect("validated session")
                })
            })
            .expect_err("reported entry failure");
        let faults: Vec<_> = error.faults().collect();
        if signal {
            assert!(matches!(
                faults.as_slice(),
                [execute::Fault::Worker(execute::Worker::Failed { cpu, handoff: None })]
                    if *cpu == failed
            ));
        } else {
            assert_eq!(faults.len(), 2);
            assert!(faults.iter().any(|fault| matches!(
                fault,
                execute::Fault::Control(execute::Cause::WorkerFailed { cpu }) if *cpu == failed
            )));
            assert!(faults.iter().any(|fault| matches!(
                fault,
                execute::Fault::Worker(execute::Worker::Entry {
                    cpu,
                    source: Ok(bus::Event::Failed),
                    bus: bus::Report::Clean,
                    handoff: None,
                }) if *cpu == failed
            )));
        }
    }
}

pub fn cancel_gated_startup() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPU");
    for cancellation in [
        Cancellation::BeforeInstall,
        Cancellation::AfterInstall,
        Cancellation::ObserverFailure,
    ] {
        let runtime = process::Process::pinned([cpu]).expect("one process worker");
        let run = || {
            runtime.watch_gated(
                [cancellation],
                |cancellation, context, gate| {
                    if matches!(cancellation, Cancellation::BeforeInstall) {
                        // Installed cannot be published before this signal. The control
                        // set registers the signal first and selects the first ready
                        // descriptor, leaving Installed unread for the handoff.
                        try_terminate().expect("pre-install termination");
                    }
                    let executor = context.try_build(PROFILE_CONFIG);
                    executor
                        .as_ref()
                        .map_err(|error| error.kind())
                        .expect("worker executor");
                    let request = {
                        let generation = executor.ok().expect("validated executor");
                        let result = generation.run(
                            (),
                            (),
                            |_, _, core| {
                                let result = core.with_app(Empty {}, |app| {
                                    if matches!(cancellation, Cancellation::AfterInstall) {
                                        try_terminate().expect("installed termination");
                                    }
                                    drop(gate);
                                    app.run().expect("worker shutdown")
                                });
                                result
                                    .as_ref()
                                    .map_err(|error| error.cause())
                                    .expect("worker application");
                                result.ok().expect("validated application")
                            },
                            &mut (),
                        );
                        result
                            .as_ref()
                            .map_err(|error| error.cause())
                            .expect("worker teardown");
                        result.ok().expect("validated teardown")
                    };
                    Ok::<_, Infallible>(request)
                },
                ClosedWatch,
            )
        };
        match cancellation {
            Cancellation::ObserverFailure => {
                // Admit worker slots and failure storage, then reject the observer's
                // poll set before it can consume the worker's Installed event.
                let error = Tracker::fail_after(2, run).expect_err("observer allocation");
                let mut failures = 0;
                for failure in error.faults() {
                    assert!(matches!(
                        failure,
                        execute::Fault::Control(execute::Cause::Allocation(
                            alloc::Error::Exhausted
                        ))
                    ));
                    failures += 1;
                }
                assert_eq!(failures, 1);
            }
            _ => {
                let result = run();
                assert!(
                    result.is_ok(),
                    "startup cancellation {cancellation:?}: {result:?}"
                );
            }
        }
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
    type Heartbeat = Self;

    fn ready(self) -> Result<Self::Heartbeat, Self::Error> {
        Err(Error::Ready)
    }
}

impl watch::Heartbeat<Error> for ClosedWatch {
    fn period(&self) -> Positive {
        Positive::from_secs::<1>()
    }

    fn pulse(&self) -> Result<(), Error> {
        Err(Error::Pulse)
    }

    fn draining(&self) -> Result<(), Error> {
        Err(Error::Drain)
    }
}

pub fn try_terminate() -> Result<(), Errno> {
    // SAFETY: the isolated test process owns its installed SIGTERM receiver.
    let result = unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
    // SAFETY: kill returns zero or -1 with errno on this thread.
    unsafe { kernel::raw::Status::new(result).try_zero::<Backend, Errno>() }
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
    Pulse,
    Drain,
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
