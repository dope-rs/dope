use crate::{
    process::{
        self,
        control::{self, Mode},
        failure::{
            bus::{Event, Read, Report},
            execute,
        },
        gate,
        runtime::{Builder, Output},
    },
    random::{Namespace, derive_seed},
};
use dope_core::{
    Errno,
    driver::Seed,
    executor::Requested,
    platform::{
        affinity::{self, Binding},
        thread,
    },
};
use o3::alloc;
use std::marker;

type Native<'a, I, E, X> = thread::Workers<'a, Task<I, E, X>, Output<X>, Parent>;

pub(super) fn stop<I, E, X>(values: &mut Native<'_, I, E, X>) -> Option<Errno> {
    let mut first = None;
    for parent in values.parents_mut() {
        let error = parent.stop();
        if first.is_none() {
            first = error;
        }
    }
    first
}

pub(super) fn finish<S, F, I, E: Entry<I, X>, X>(
    mut values: Native<'_, I, E, X>,
    mut failures: Vec<execute::Worker<X>>,
    outcome: Result<control::Readiness, execute::Cause<S, F>>,
    stopped: Option<Errno>,
) -> Result<(), execute::Error<S, X, F>> {
    let ready = match &outcome {
        Ok(ready) => *ready,
        Err(_) => control::Readiness::Cancelled,
    };
    for parent in values.parents_mut() {
        parent.handoff::<E>(ready);
    }
    for (parent, output) in values.finish() {
        let cpu = parent.cpu;
        let handoff = parent.handoff;
        let failure = match output {
            control::Outcome::Done(()) => match handoff {
                None => continue,
                Some(source) => execute::Worker::Bus {
                    cpu,
                    source: execute::Bus::Read(source),
                },
            },
            control::Outcome::Failed {
                output: Err(Failure::Affinity(source)),
                report: bus,
            } => execute::Worker::Affinity {
                cpu,
                source,
                bus,
                handoff,
            },
            control::Outcome::Failed {
                output: Err(Failure::Entry(source)),
                report: bus,
            } => execute::Worker::Entry {
                cpu,
                source,
                bus,
                handoff,
            },
            control::Outcome::Failed {
                output: Ok(()),
                report: Report::Clean,
            } => execute::Worker::Failed { cpu, handoff },
            control::Outcome::Failed {
                output: Ok(()),
                report: Report::Failed(source),
            } => execute::Worker::Bus {
                cpu,
                source: execute::Bus::Write { source, handoff },
            },
        };
        // SAFETY: scope reserves one slot for each registered worker.
        // finish yields each started worker once, with at most one failure.
        unsafe { alloc::raw::Vacant::new(&mut failures) }.insert(failure);
    }
    match outcome {
        Ok(_) => execute::Error::finish(stopped, failures),
        Err(error) => Err(execute::Error::failed(error, stopped, failures)),
    }
}

#[derive(Clone)]
pub(super) struct Plain<E>(pub(super) E);

#[derive(Clone)]
pub(super) struct Gated<E>(pub(super) E);

pub(super) trait Entry<I, X>: Mode + Clone + Send {
    fn run<'run>(
        self,
        input: I,
        context: process::Context<'run>,
    ) -> Result<Requested<process::Shutdown<'run>>, X>;
}

impl<I, E, X> Entry<I, X> for Plain<E>
where
    E: for<'run> Fn(I, process::Context<'run>) -> Result<Requested<process::Shutdown<'run>>, X>
        + Clone
        + Send,
{
    fn run<'run>(
        self,
        input: I,
        context: process::Context<'run>,
    ) -> Result<Requested<process::Shutdown<'run>>, X> {
        (self.0)(input, context)
    }
}

impl<I, E, X> Entry<I, X> for Gated<E>
where
    E: for<'run> Fn(
            I,
            process::Context<'run>,
            gate::Closed<'run>,
        ) -> Result<Requested<process::Shutdown<'run>>, X>
        + Clone
        + Send,
{
    fn run<'run>(
        self,
        input: I,
        context: process::Context<'run>,
    ) -> Result<Requested<process::Shutdown<'run>>, X> {
        let (context, gate) = context.gated();
        (self.0)(input, context, gate)
    }
}

impl<E> Mode for Plain<E> {
    const GATED: bool = false;
}

impl<E> Mode for Gated<E> {
    const GATED: bool = true;
}

const RANDOM_NAMESPACE: Namespace = Namespace::new(*b"\0worker\0");

pub(super) enum Failure<X> {
    Affinity(affinity::Error),
    Entry(X),
}

pub(super) struct Task<I, E, X> {
    cpu: affinity::Cpu,
    input: I,
    peer: control::Worker,
    seed: Seed,
    entry: E,
    output: marker::PhantomData<fn() -> X>,
}

pub(super) struct Parent {
    pub(super) main: Option<control::Main>,
    pub(super) cpu: affinity::Cpu,
    handoff: Option<Read>,
}

impl<I, E, X> Task<I, E, X> {
    pub(super) fn push<S, F>(
        values: &mut Builder<I, E, X>,
        cpu: affinity::Cpu,
        input: I,
        seed: &Seed,
        index: usize,
        entry: E,
    ) -> Result<(), execute::Cause<S, F>> {
        let (main, peer) = control::Main::try_pair()
            .map_err(|source| execute::Cause::WorkerBus { cpu, source })?;
        values
            .try_push(
                Self {
                    cpu,
                    input,
                    peer,
                    seed: derive_seed(seed, RANDOM_NAMESPACE.instance(index as u64)),
                    entry,
                    output: marker::PhantomData,
                },
                Parent {
                    main: Some(main),
                    cpu,
                    handoff: None,
                },
            )
            .map_err(execute::Cause::Allocation)
    }
}

impl<I: Send, E: Entry<I, X>, X: Send> thread::Task for Task<I, E, X> {
    type Output = Output<X>;

    fn run(self) -> Self::Output {
        let Self {
            cpu,
            input,
            peer,
            seed,
            entry,
            output: _,
        } = self;
        peer.run(|shutdown| {
            let affinity = match Binding::bind(cpu) {
                Ok(affinity) => affinity,
                Err(error) => {
                    let _ = shutdown.source.send(Event::Failed);
                    return Err(Failure::Affinity(error));
                }
            };
            let context = process::Context::new(affinity, seed, shutdown.source);
            entry.run(input, context).map(drop).map_err(Failure::Entry)
        })
    }
}

impl Parent {
    fn stop(&mut self) -> Option<Errno> {
        match self.main.take()?.stop() {
            Ok(main) => {
                self.main = Some(main);
                None
            }
            Err(source) => {
                self.handoff = Some(Read::Stopped(source));
                Some(source)
            }
        }
    }

    fn handoff<M: control::Mode>(&mut self, ready: control::Readiness) {
        if let Some(main) = self.main.take() {
            self.handoff = main.handoff::<M>(ready);
        }
    }
}
