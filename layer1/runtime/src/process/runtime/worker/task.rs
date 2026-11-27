use std::marker;

use dope_core::{
    platform::{affinity, affinity::Binding, thread},
    random,
};

use crate::process::{
    self,
    failure::{bus::{Event, Read}, execute},
    runtime::{bus, worker, worker::Entry},
};

const RANDOM_NAMESPACE: crate::random::Namespace = crate::random::Namespace::new(*b"\0worker\0");

pub(in crate::process::runtime) enum Failure<X> {
    Affinity(affinity::Error),
    Entry(X),
}

pub(in crate::process::runtime) struct Task<I, E, X> {
    cpu: affinity::Cpu,
    input: I,
    peer: bus::Worker,
    seed: random::Seed,
    entry: E,
    output: marker::PhantomData<fn() -> X>,
}

pub(in crate::process::runtime) struct Parent {
    pub(in crate::process::runtime) main: Option<bus::Main>,
    pub(in crate::process::runtime) cpu: affinity::Cpu,
    pub(super) handoff: Option<Read>,
}

pub(in crate::process::runtime) type Output<X> = bus::Outcome<(), Failure<X>>;

impl<I, E, X> Task<I, E, X> {
    pub(in crate::process::runtime) fn push<S, F>(
        values: &mut worker::Builder<I, E, X>,
        cpu: affinity::Cpu,
        input: I,
        seed: &random::Seed,
        index: usize,
        entry: E,
    ) -> Result<(), execute::Cause<S, F>> {
        let (main, peer) = bus::Main::try_pair()
            .map_err(|source| execute::Cause::WorkerBus { cpu, source })?;
        values.try_push(
            Self {
                cpu,
                input,
                peer,
                seed: crate::random::derive_seed(seed, RANDOM_NAMESPACE.instance(index as u64)),
                entry,
                output: marker::PhantomData,
            },
            Parent {
                main: Some(main),
                cpu,
                handoff: None,
            },
        ).map_err(execute::Cause::Allocation)
    }
}

impl<I: Send, E: Entry<I, X>, X: Send> thread::Task for Task<I, E, X> {
    type Output = Output<X>;

    fn run(self) -> Self::Output {
        let Self { cpu, input, peer, seed, entry, output: _ } = self;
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
    pub(super) fn stop(&mut self) -> Option<dope_core::Errno> {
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

    pub(super) fn handoff<M: bus::Mode>(&mut self, readiness: bus::Readiness) {
        if let Some(main) = self.main.take() {
            self.handoff = main.handoff::<M>(readiness);
        }
    }
}
