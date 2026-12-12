use crate::process::{
    self, control,
    failure::{config, create, execute},
    gate, watch,
};
use dope_core::{
    driver::Seed,
    executor::Requested,
    platform::{affinity, thread},
};
use o3::alloc;
use std::{convert::Infallible, iter, num::NonZeroUsize};

mod buses;
mod sealed;
mod task;

use sealed::Parent;
use task::{Entry, Failure, Gated, Plain, Task};

type Output<X> = control::Outcome<(), Failure<X>>;
type Builder<I, E, X> = thread::Builder<Task<I, E, X>, Output<X>, Parent>;

/// Owns workers through cooperative shutdown and joining.
/// Enter on the original thread during single-threaded startup; entries must observe shutdown and return.
/// Every started worker is joined. Heartbeats cannot interrupt stalled workers or bound the wait.
pub struct Runtime {
    head: affinity::Cpu,
    tail: Vec<affinity::Cpu>,
}

impl Runtime {
    pub fn pinned(cpus: impl IntoIterator<Item = affinity::Cpu>) -> Result<Self, create::Error> {
        let mut cpus = cpus.into_iter();
        let Some(head) = cpus.next() else {
            return Err(create::Error::Config(config::Error::Empty));
        };
        let mut tail = Vec::new();
        alloc::VecExt::try_reserve(&mut tail, cpus.size_hint().0)?;
        for cpu in cpus {
            if cpu == head || tail.contains(&cpu) {
                return Err(create::Error::Config(config::Error::DuplicateCpu(cpu)));
            }
            alloc::VecExt::try_vacant::<true>(&mut tail)?.insert(cpu);
        }
        Ok(Self { head, tail })
    }

    pub fn count(&self) -> NonZeroUsize {
        NonZeroUsize::MIN.saturating_add(self.tail.len())
    }

    /// Runs workers whose application readiness is their executor-install edge.
    pub fn run<R, E, X>(self, items: R, entry: E) -> Result<(), execute::Error<Infallible, X>>
    where
        R: IntoIterator<Item: Send, IntoIter: ExactSizeIterator>,
        E: for<'run> Fn(
                R::Item,
                process::Context<'run>,
            ) -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, Plain(entry))?;
        sealed::plain(values)
    }

    /// Runs workers and supervises an explicit steady-state heartbeat.
    pub fn run_watched<R, N, E, X>(
        self,
        items: R,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<N::Error, X>>
    where
        R: IntoIterator<Item: Send, IntoIter: ExactSizeIterator>,
        N: watch::Notify,
        E: for<'run> Fn(
                R::Item,
                process::Context<'run>,
            ) -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, Plain(entry))?;
        sealed::watched(values, notify)
    }

    /// Runs gated workers and supervises an explicit steady-state heartbeat.
    pub fn watch_gated<R, N, E, X>(
        self,
        items: R,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<N::Error, X>>
    where
        R: IntoIterator<Item: Send, IntoIter: ExactSizeIterator>,
        N: watch::Notify,
        E: for<'run> Fn(
                R::Item,
                process::Context<'run>,
                gate::Closed<'run>,
            ) -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, Gated(entry))?;
        sealed::watched(values, notify)
    }

    /// Replicates prior inputs and moves the original owner into the final CPU.
    pub fn fork_gated<O, I, F, R, N, E, X>(
        self,
        owner: O,
        items: R,
        issue: impl Fn(&O, R::Item) -> Result<I, F>,
        finish: impl FnOnce(O, R::Item) -> I,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<N::Error, X, F>>
    where
        R: IntoIterator<IntoIter: ExactSizeIterator>,
        I: Send,
        N: watch::Notify,
        E: for<'run> Fn(
                I,
                process::Context<'run>,
                gate::Closed<'run>,
            ) -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let count = self.count();
        let mut items = Input::new(items.into_iter(), count)?;
        let mut values = Builder::try_new(count.get()).map_err(execute::Cause::Allocation)?;
        let seed = Seed::acquire().map_err(execute::Cause::Entropy)?;
        let entry = Gated(entry);
        let mut last_cpu = self.head;
        let mut last = items.next(0)?;
        for (index, cpu) in self.tail.into_iter().enumerate() {
            let next = items.next(index + 1)?;
            let input = issue(&owner, last).map_err(|cause| execute::Cause::Replica {
                cpu: last_cpu,
                cause,
            })?;
            Task::push(&mut values, last_cpu, input, &seed, index, entry.clone())?;
            last_cpu = cpu;
            last = next;
        }
        items.finish()?;
        Task::push(
            &mut values,
            last_cpu,
            finish(owner, last),
            &seed,
            count.get() - 1,
            entry,
        )?;
        sealed::watched(values, notify)
    }

    fn prepare<R, E, X, S>(
        self,
        items: R,
        entry: E,
    ) -> Result<Builder<R::Item, E, X>, execute::Cause<S>>
    where
        R: IntoIterator<IntoIter: ExactSizeIterator>,
        E: Entry<R::Item, X>,
    {
        let count = self.count();
        let mut items = Input::new(items.into_iter(), count)?;
        let mut values = Builder::try_new(count.get())?;
        let seed = Seed::acquire().map_err(execute::Cause::Entropy)?;
        let cpus = iter::once(self.head).chain(self.tail);
        for (index, (cpu, entry)) in cpus.zip(iter::repeat_n(entry, count.get())).enumerate() {
            Task::push(&mut values, cpu, items.next(index)?, &seed, index, entry)?;
        }
        items.finish()?;
        Ok(values)
    }
}

struct Input<I> {
    source: I,
    required: NonZeroUsize,
}

impl<I: ExactSizeIterator> Input<I> {
    fn new<S, F>(source: I, required: NonZeroUsize) -> Result<Self, execute::Cause<S, F>> {
        let actual = source.len();
        if actual != required.get() {
            return Err(execute::Cause::ResourceCount { actual, required });
        }
        Ok(Self { source, required })
    }

    fn next<S, F>(&mut self, yielded: usize) -> Result<I::Item, execute::Cause<S, F>> {
        self.source.next().ok_or(execute::Cause::ResourceIterator {
            yielded,
            required: self.required,
        })
    }

    fn finish<S, F>(&mut self) -> Result<(), execute::Cause<S, F>> {
        if self.source.next().is_some() {
            return Err(execute::Cause::ResourceIterator {
                yielded: self.required.get().saturating_add(1),
                required: self.required,
            });
        }
        Ok(())
    }
}
