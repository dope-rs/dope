use crate::process::{
    self, control,
    failure::{config, create, execute},
    gate, watch,
    watch::Failure,
};
use dope_core::{dope_sys::thread, driver::Seed, executor::Requested, platform::affinity};
use o3::{alloc, base::cell::region, mem};
use std::{convert::Infallible, iter, num::NonZeroUsize};

mod task;
mod workers;

use task::{Entry, Gated, Plain, Task};
use workers::Parent;

type Output<X> = control::Outcome<(), Failure<X>>;
struct Builder<'id, I, E, X> {
    tasks: thread::Builder<Task<I, E, X>, Output<X>, Parent<'id>>,
    live: mem::raw::Cohort<'id>,
}

impl<'id, I, E, X> Builder<'id, I, E, X> {
    fn try_new(seed: region::Seed<'id>, count: usize) -> Result<Self, alloc::Error> {
        Ok(Self {
            tasks: thread::Builder::try_new(count)?,
            live: mem::raw::Cohort::new(seed),
        })
    }
}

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
        alloc::Global.try_reserve(&mut tail, cpus.size_hint().0)?;
        for cpu in cpus {
            if cpu == head || tail.contains(&cpu) {
                return Err(create::Error::Config(config::Error::DuplicateCpu(cpu)));
            }
            alloc::raw::Vacant::try_one::<true>(&mut tail)?.insert(cpu);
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
        region::Seed::scope(&mut (), |brand, ()| {
            let values = self.prepare(brand, items, Plain(entry))?;
            workers::plain(values)
        })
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
        region::Seed::scope(&mut (), |brand, ()| {
            let values = self.prepare(brand, items, Plain(entry))?;
            workers::watched(values, notify)
        })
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
        region::Seed::scope(&mut (), |brand, ()| {
            let values = self.prepare(brand, items, Gated(entry))?;
            workers::watched(values, notify)
        })
    }

    /// Replicates prior inputs and moves the original owner into the final CPU.
    pub fn fork_gated<O, I, F, R, N, E, X>(
        self,
        owner: O,
        items: R,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<N::Error, X, F>>
    where
        R: IntoIterator<IntoIter: ExactSizeIterator>,
        I: Send + From<(O, R::Item)> + for<'a> TryFrom<(&'a O, R::Item), Error = F>,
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
        region::Seed::scope(&mut (), |brand, ()| {
            let mut values =
                Builder::try_new(brand, count.get()).map_err(execute::Cause::Allocation)?;
            let seed = Seed::acquire().map_err(execute::Cause::Entropy)?;
            let entry = Gated(entry);
            let mut last_cpu = self.head;
            let mut last = items.next(0)?;
            for (index, cpu) in self.tail.into_iter().enumerate() {
                let next = items.next(index + 1)?;
                let input =
                    I::try_from((&owner, last)).map_err(|cause| execute::Cause::Replica {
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
                I::from((owner, last)),
                &seed,
                count.get() - 1,
                entry,
            )?;
            workers::watched(values, notify)
        })
    }

    fn prepare<'id, R, E, X, S>(
        self,
        brand: region::Seed<'id>,
        items: R,
        entry: E,
    ) -> Result<Builder<'id, R::Item, E, X>, execute::Cause<S>>
    where
        R: IntoIterator<IntoIter: ExactSizeIterator>,
        E: Entry<R::Item, X>,
    {
        let count = self.count();
        let mut items = Input::new(items.into_iter(), count)?;
        let mut values = Builder::try_new(brand, count.get())?;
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
