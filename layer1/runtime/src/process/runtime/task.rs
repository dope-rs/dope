use crate::{
    process::{
        self,
        control::{self, Mode},
        failure::{bus::Event, execute},
        gate,
        runtime::{Builder, Output, sealed::Parent},
    },
    random::{Namespace, derive_seed},
};
use dope_core::{
    driver::Seed,
    executor::Requested,
    platform::{
        affinity::{self, Binding},
        thread,
    },
};
use std::marker;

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
                Parent::new(cpu, main),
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
