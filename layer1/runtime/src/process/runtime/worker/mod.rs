//! Worker assignment, execution, and return state.
use dope_core::platform::thread;
use o3::alloc::VecExt as _;

use crate::process::{
    STACK,
    failure::{bus::Report, execute},
    runtime::{bus, worker},
};

pub(in crate::process::runtime) mod bound;
mod entries;
pub(in crate::process::runtime) mod task;
pub(super) use entries::{Entry, Gated, Plain};
use task::{Failure, Output, Parent, Task};

pub(super) type Builder<I, E, X> = thread::Builder<Task<I, E, X>, Output<X>, Parent>;

struct Slots<'run, I, E, X> {
    values: thread::Workers<'run, Task<I, E, X>, Output<X>, Parent>,
    failures: Vec<execute::Worker<X>>,
}
#[must_use = "running workers must be stopped"]
pub(super) struct Running<'run, I, E, X> {
    slots: Slots<'run, I, E, X>,
}
#[must_use = "stopping workers must be returned"]
pub(super) struct Stopping<'run, I, E, X> {
    slots: Slots<'run, I, E, X>,
    stop: Option<dope_core::Errno>,
}

pub(in crate::process::runtime) fn scope<'r, I, E, X, S, F>(
    values: Builder<I, E, X>,
    run: impl for<'workers> FnOnce(Running<'workers, I, E, X>)
        -> Result<(), execute::Error<'r, S, X, F>>,
) -> Result<(), execute::Error<'r, S, X, F>>
where
    I: Send,
    E: worker::Entry<I, X>,
    X: Send,
{
    values.scope(move |values| {
        let failures = Vec::try_new(values.entries().len())
            .map_err(execute::Cause::Allocation)?;
        let mut running = Running {
            slots: Slots { values, failures },
        };
        if let Err((parent, source)) = running.slots.values.start(STACK) {
            let cpu = parent.cpu;
            return Err(running
                .stop()
                .fail(execute::Cause::WorkerSpawn { cpu, source }));
        }
        run(running)
    })
}

impl<'run, I, E, X> Running<'run, I, E, X> {
    pub(super) fn count(&self) -> usize {
        self.slots.values.entries().len()
    }

    pub(in crate::process::runtime) fn scope<R>(
        &self,
        apply: impl for<'id> FnOnce(bound::Bound<'id, I, E, X>) -> R,
    ) -> R {
        // SAFETY: Running retains every initial Main; only consuming stop removes one.
        apply(unsafe { bound::Bound::new(self.slots.values.entries()) })
    }

    pub(in crate::process::runtime) fn stop(self) -> Stopping<'run, I, E, X> {
        let Self { mut slots } = self;
        let mut stop = None;
        for parent in slots.values.parents_mut() {
            let source = parent.stop();
            if stop.is_none() {
                stop = source;
            }
        }
        Stopping { slots, stop }
    }
}

impl<'run, I, E, X> Stopping<'run, I, E, X> {
    pub(in crate::process::runtime) fn try_scope<R>(
        &self,
        apply: impl for<'id> FnOnce(bound::Bound<'id, I, E, X>) -> R,
    ) -> Option<R> {
        if self.stop.is_some() {
            return None;
        }
        // SAFETY: every successful stop restored its Main, retained by this loan.
        Some(apply(unsafe {
            bound::Bound::new(self.slots.values.entries())
        }))
    }

    pub(in crate::process::runtime) fn clean<'r, S, F>(
        self,
        readiness: bus::Readiness,
    ) -> Result<(), execute::Error<'r, S, X, F>>
    where
        E: worker::Entry<I, X>,
    {
        let Self { slots, stop } = self;
        let workers = slots.finish(readiness);
        execute::Error::finish(stop, workers)
    }

    pub(in crate::process::runtime) fn fail<'r, S, F>(
        self,
        control: execute::Cause<S, F>,
    ) -> execute::Error<'r, S, X, F>
    where
        E: worker::Entry<I, X>,
    {
        let Self { slots, stop } = self;
        let workers = slots.finish(bus::Readiness::Cancelled);
        execute::Error::failed(control, stop, workers)
    }
}

impl<'run, I, E, X> Slots<'run, I, E, X> {
    fn finish(self, readiness: bus::Readiness) -> Vec<execute::Worker<X>>
    where
        E: worker::Entry<I, X>,
    {
        let Self {
            values: mut slots,
            mut failures,
        } = self;
        for parent in slots.parents_mut() {
            parent.handoff::<E>(readiness);
        }
        for (parent, output) in slots.finish() {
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
        failures
    }
}
