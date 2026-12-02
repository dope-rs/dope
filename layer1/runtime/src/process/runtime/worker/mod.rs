//! Worker assignment, execution, and return state.
use std::{convert::Infallible, ops::ControlFlow};

use dope_core::{
    Errno,
    dope_sys::thread::signal::Signal as _,
    platform::{affinity::Cpu, signal, thread},
};
use o3::alloc::VecExt as _;

use crate::process::{
    STACK,
    failure::{
        bus::{Drain, DrainCause, Event, Report, Shutdown, Startup, State},
        execute,
    },
    runtime::bus,
    watch,
};

mod bound;
mod clock;
mod entries;
pub(in crate::process::runtime) mod task;
use bound::Buses;
use clock::Clock;
pub(super) use entries::{Entry, Gated, Plain};
use task::{Failure, Output, Parent, Task};

pub(super) type Builder<I, E, X> = thread::Builder<Task<I, E, X>, Output<X>, Parent>;
type Native<'a, I, E, X> = thread::Workers<'a, Task<I, E, X>, Output<X>, Parent>;

pub(super) fn plain<I, E, X>(
    values: Builder<I, E, X>,
    source: signal::Source<'_>,
) -> Result<(), execute::Error<Infallible, X>>
where
    I: Send,
    E: Entry<I, X>,
    X: Send,
{
    values.scope(move |mut values| {
        let count = values.entries().len();
        let failures = Vec::try_new(count).map_err(execute::Cause::Allocation)?;
        let outcome = match values.start(STACK) {
            Err((parent, source)) => Err(execute::Cause::WorkerSpawn {
                cpu: parent.cpu,
                source,
            }),
            Ok(()) => 'observe: {
                // SAFETY: successful start retains every initial Main endpoint.
                let mut buses = match unsafe { Buses::running(&source, values.entries()) } {
                    Ok(buses) => buses,
                    Err(error) => break 'observe Err(execute::Cause::Allocation(error)),
                };
                match ready::<Infallible, Infallible, I, E, X>(&source, count, &mut buses) {
                    Err(error) => break 'observe Err(error),
                    Ok(false) => break 'observe Ok(()),
                    Ok(true) => {}
                }
                match buses.wait() {
                    Err(error) => Err(execute::Cause::Poll(error)),
                    Ok(ControlFlow::Break(())) => {
                        source.wait().map_err(execute::Cause::TerminationWait)
                    }
                    Ok(ControlFlow::Continue((cpu, event))) => Err(unexpected(event, cpu)),
                }
            }
        };
        let stopped = stop(&mut values);
        finish(
            values,
            failures,
            outcome.map(|()| bus::Readiness::Required),
            stopped,
        )
    })
}

pub(super) fn watched<I, N, E, X, F>(
    values: Builder<I, E, X>,
    source: signal::Source<'_>,
    notify: N,
) -> Result<(), execute::Error<N::Error, X, F>>
where
    I: Send,
    N: watch::Notify,
    E: Entry<I, X>,
    X: Send,
{
    values.scope(move |mut values| {
        let count = values.entries().len();
        let failures = Vec::try_new(count).map_err(execute::Cause::Allocation)?;
        let observed = match values.start(STACK) {
            Err((parent, source)) => Err(execute::Cause::WorkerSpawn {
                cpu: parent.cpu,
                source,
            }),
            Ok(()) => {
                let notify = notify;
                'observe: {
                    // SAFETY: successful start retains every initial Main endpoint.
                    let mut buses = match unsafe { Buses::running(&source, values.entries()) } {
                        Ok(buses) => buses,
                        Err(error) => break 'observe Err(execute::Cause::Allocation(error)),
                    };
                    match ready::<N::Error, F, I, E, X>(&source, count, &mut buses) {
                        Err(error) => break 'observe Err(error),
                        Ok(false) => break 'observe Ok(None),
                        Ok(true) => {}
                    }
                    let beat = match notify.ready() {
                        Ok(beat) => beat,
                        Err(error) => break 'observe Err(execute::Cause::WatchReady(error)),
                    };
                    let mut clock = match Clock::new::<N::Error, F>(beat) {
                        Ok(clock) => clock,
                        Err(error) => break 'observe Err(error),
                    };
                    let result = loop {
                        match buses.poll(clock.timeout()) {
                            Err(error) => break Err(execute::Cause::Poll(error)),
                            Ok(None) => {
                                if let Err(error) = clock.idle::<N::Error, F>() {
                                    break Err(error);
                                }
                            }
                            Ok(Some(ControlFlow::Break(()))) => {
                                break source.wait().map_err(execute::Cause::TerminationWait);
                            }
                            Ok(Some(ControlFlow::Continue((cpu, event)))) => {
                                break Err(unexpected(event, cpu));
                            }
                        }
                    };
                    drop(buses);
                    match result {
                        Ok(()) => Ok(Some(clock)),
                        Err(error) => Err(error),
                    }
                }
            }
        };
        let stopped = stop(&mut values);
        let outcome = match observed {
            Err(error) => Err(error),
            Ok(None) => Ok(bus::Readiness::Cancelled),
            Ok(Some(mut clock)) => 'drain: {
                if stopped.is_some() {
                    break 'drain Ok(bus::Readiness::Required);
                }
                // SAFETY: every successful stop restored its Main; this loan
                // ends before the next mutable parent access in finish.
                let mut buses = match unsafe { Buses::stopped(values.entries()) } {
                    Ok(buses) => buses,
                    Err(error) => break 'drain Err(execute::Cause::Allocation(error)),
                };
                let mut drained = 0;
                let mut done = 0;
                while E::GATED && drained != count {
                    let (cpu, event) = match buses.poll(clock.timeout()) {
                        Err(error) => break 'drain Err(execute::Cause::Poll(error)),
                        Ok(Some(event)) => event,
                        Ok(None) => {
                            if let Err(error) = clock.idle::<N::Error, F>() {
                                break 'drain Err(error);
                            }
                            continue;
                        }
                    };
                    match execute::Cause::<N::Error, F>::received(event, cpu) {
                        Err(error) => break 'drain Err(error),
                        Ok(Event::Drain) => drained += 1,
                        Ok(Event::Done) => done += 1,
                        Ok(event) => {
                            break 'drain Err(execute::Cause::BusState(State::DrainEvent(Drain {
                                cause: DrainCause::Event { cpu, event },
                                workers: count,
                                drained,
                                done,
                            })));
                        }
                    }
                    if done == count && drained != count {
                        break 'drain Err(execute::Cause::BusState(State::DrainOrder(Drain {
                            cause: DrainCause::Order,
                            workers: count,
                            drained,
                            done,
                        })));
                    }
                }
                if let Err(error) = clock.draining::<N::Error, F>() {
                    break 'drain Err(error);
                }
                while done != count {
                    let (cpu, event) = match buses.poll(clock.timeout()) {
                        Err(error) => break 'drain Err(execute::Cause::Poll(error)),
                        Ok(Some(event)) => event,
                        Ok(None) => {
                            if let Err(error) = clock.idle::<N::Error, F>() {
                                break 'drain Err(error);
                            }
                            continue;
                        }
                    };
                    match execute::Cause::<N::Error, F>::received(event, cpu) {
                        Err(error) => break 'drain Err(error),
                        Ok(Event::Done) => done += 1,
                        Ok(event) => {
                            break 'drain Err(execute::Cause::BusState(State::ShutdownEvent(
                                Shutdown {
                                    cpu,
                                    event,
                                    workers: count,
                                    done,
                                },
                            )));
                        }
                    }
                }
                Ok(bus::Readiness::Required)
            }
        };
        finish(values, failures, outcome, stopped)
    })
}

fn ready<S, F, I, E: Entry<I, X>, X>(
    source: &signal::Source<'_>,
    count: usize,
    buses: &mut Buses<'_, I, E, X, true>,
) -> Result<bool, execute::Cause<S, F>> {
    let mut installs = count;
    let mut ready = if E::GATED { count } else { 0 };
    while installs != 0 || ready != 0 {
        let (cpu, event) = match buses.poll(-1).map_err(execute::Cause::Poll)? {
            None => continue,
            Some(ControlFlow::Break(())) => {
                source.wait().map_err(execute::Cause::TerminationWait)?;
                return Ok(false);
            }
            Some(ControlFlow::Continue(event)) => event,
        };
        match execute::Cause::<S, F>::received(event, cpu)? {
            Event::Installed if installs != 0 => installs -= 1,
            Event::Ready if ready != 0 => ready -= 1,
            event => {
                return Err(execute::Cause::BusState(State::StartupEvent(Startup {
                    cpu,
                    event,
                    workers: count,
                    installed: installs,
                    ready,
                    gated: E::GATED,
                })));
            }
        }
    }
    Ok(true)
}

fn unexpected<S, F>(
    event: Result<Event, crate::process::failure::bus::Read>,
    cpu: Cpu,
) -> execute::Cause<S, F> {
    match execute::Cause::received(event, cpu) {
        Err(error) => error,
        Ok(event) => execute::Cause::BusState(State::RuntimeEvent { cpu, event }),
    }
}

fn stop<I, E, X>(values: &mut Native<'_, I, E, X>) -> Option<Errno> {
    let mut first = None;
    for parent in values.parents_mut() {
        let error = parent.stop();
        if first.is_none() {
            first = error;
        }
    }
    first
}

fn finish<S, F, I, E: Entry<I, X>, X>(
    mut values: Native<'_, I, E, X>,
    mut failures: Vec<execute::Worker<X>>,
    outcome: Result<bus::Readiness, execute::Cause<S, F>>,
    stopped: Option<Errno>,
) -> Result<(), execute::Error<S, X, F>> {
    let readiness = match &outcome {
        Ok(readiness) => *readiness,
        Err(_) => bus::Readiness::Cancelled,
    };
    for parent in values.parents_mut() {
        parent.handoff::<E>(readiness);
    }
    for (parent, output) in values.finish() {
        let cpu = parent.cpu;
        let handoff = parent.handoff;
        let failure = match output {
            bus::Outcome::Done(()) => match handoff {
                None => continue,
                Some(source) => execute::Worker::Bus {
                    cpu,
                    source: execute::Bus::Read(source),
                },
            },
            bus::Outcome::Failed {
                output: Err(Failure::Affinity(source)),
                report: bus,
            } => execute::Worker::Affinity {
                cpu,
                source,
                bus,
                handoff,
            },
            bus::Outcome::Failed {
                output: Err(Failure::Entry(source)),
                report: bus,
            } => execute::Worker::Entry {
                cpu,
                source,
                bus,
                handoff,
            },
            bus::Outcome::Failed {
                output: Ok(()),
                report: Report::Clean,
            } => execute::Worker::Failed { cpu, handoff },
            bus::Outcome::Failed {
                output: Ok(()),
                report: Report::Failed(source),
            } => execute::Worker::Bus {
                cpu,
                source: execute::Bus::Write { source, handoff },
            },
        };
        // SAFETY: scope reserves one slot for each registered worker.
        // finish yields each started worker once, with at most one failure.
        unsafe { o3::alloc::raw::Vacant::new(&mut failures) }.insert(failure);
    }
    match outcome {
        Ok(_) => execute::Error::finish(stopped, failures),
        Err(error) => Err(execute::Error::failed(error, stopped, failures)),
    }
}
