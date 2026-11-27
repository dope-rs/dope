use std::{convert::Infallible, iter, num::NonZeroUsize};

use dope_core::{
    platform::{affinity, signal},
    random,
};
use o3::{alloc, mem::slot};

use crate::process::{
    self,
    failure::{config, create, execute},
    gate, watch,
};

pub(in crate::process) use crate::process::lifecycle as bus;
mod control;
pub(in crate::process) mod worker;

/// Owns process workers through cooperative shutdown and joining.
///
/// Enter on the original thread during single-threaded startup. Worker entries
/// must observe shutdown and return; every started worker is joined before these
/// methods return. A stalled worker can keep the caller waiting indefinitely.
/// Heartbeat callbacks do not interrupt worker execution.
pub struct Process {
    head: affinity::Cpu,
    tail: Vec<affinity::Cpu>,
}

impl Process {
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
            alloc::try_vacant(&mut tail)?.insert(cpu);
        }
        Ok(Self { head, tail })
    }

    pub fn count(&self) -> NonZeroUsize {
        NonZeroUsize::MIN.saturating_add(self.tail.len())
    }

    /// Runs workers whose application readiness is their executor-install edge.
    pub fn run<'r, I, R, E, X>(
        self,
        storage: slot::Vacant<'r, signal::Receiver>,
        items: R,
        entry: E,
    ) -> Result<(), execute::Error<'r, Infallible, X>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        E: for<'run> Fn(I, process::Context<'run>)
                -> Result<dope_core::executor::Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, worker::Plain::new(entry))?;
        signal::Source::scope(storage, move |signal| {
            let control = control::Control::signal(signal);
            worker::scope(values, |running| {
                let outcome = control.ready(running.count(), &running);
                let stopped = running.stop();
                match outcome {
                    Ok(()) => stopped.clean(bus::Readiness::Required),
                    Err(error) => Err(stopped.fail(error)),
                }
            })
        })
        .map_err(execute::Error::from)
    }

    /// Runs workers and supervises an explicit steady-state heartbeat.
    pub fn run_watched<'r, I, R, N, E, X>(
        self,
        storage: slot::Vacant<'r, signal::Receiver>,
        items: R,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<'r, N::Error, X>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        N: watch::Notify,
        E: for<'run> Fn(I, process::Context<'run>)
                -> Result<dope_core::executor::Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, worker::Plain::new(entry))?;
        run_watched(storage, values, notify)
    }

    /// Runs gated workers and supervises an explicit steady-state heartbeat.
    pub fn watch_gated<'r, I, R, N, E, X>(
        self,
        storage: slot::Vacant<'r, signal::Receiver>,
        items: R,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<'r, N::Error, X>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        N: watch::Notify,
        E: for<'run> Fn(I, process::Context<'run>, gate::Closed<'run>)
                -> Result<dope_core::executor::Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, worker::Gated::new(entry))?;
        run_watched(storage, values, notify)
    }

    /// Replicates prior inputs and moves the original owner into the final CPU.
    pub fn fork_gated<'r, O, T, I, F, R, N, E, X>(
        self,
        storage: slot::Vacant<'r, signal::Receiver>,
        owner: O,
        items: R,
        issue: impl Fn(&O, T) -> Result<I, F>,
        finish: impl FnOnce(O, T) -> I,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<'r, N::Error, X, F>>
    where
        R: IntoIterator<Item = T>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        N: watch::Notify,
        E: for<'run> Fn(I, process::Context<'run>, gate::Closed<'run>)
                -> Result<dope_core::executor::Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let count = self.count();
        let mut items = Input::new(items.into_iter(), count)?;
        let mut values = worker::Builder::try_new(count.get())
            .map_err(execute::Cause::Allocation)?;
        let seed = random::Seed::acquire().map_err(execute::Cause::Entropy)?;
        let entry = worker::Gated::new(entry);
        let mut last_cpu = self.head;
        let mut last = items.next(0)?;
        for (index, cpu) in self.tail.into_iter().enumerate() {
            let next = items.next(index + 1)?;
            let input = issue(&owner, last)
                .map_err(|cause| execute::Cause::Replica { cpu: last_cpu, cause })?;
            worker::task::Task::push(
                &mut values, last_cpu, input, &seed, index, entry.clone(),
            )?;
            last_cpu = cpu;
            last = next;
        }
        items.finish()?;
        worker::task::Task::push(
            &mut values, last_cpu, finish(owner, last), &seed, count.get() - 1, entry,
        )?;
        run_watched(storage, values, notify)
    }

    fn prepare<I, R, E, X, S>(
        self,
        items: R,
        entry: E,
    ) -> Result<worker::Builder<I, E, X>, execute::Cause<S>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        E: worker::Entry<I, X>,
    {
        let count = self.count();
        let mut items = Input::new(items.into_iter(), count)?;
        let mut values = worker::Builder::try_new(count.get())?;
        let seed = random::Seed::acquire().map_err(execute::Cause::Entropy)?;
        let cpus = iter::once(self.head).chain(self.tail);
        for (index, (cpu, entry)) in cpus.zip(iter::repeat_n(entry, count.get())).enumerate() {
            worker::task::Task::push(
                &mut values, cpu, items.next(index)?, &seed, index, entry,
            )?;
        }
        items.finish()?;
        Ok(values)
    }
}

fn run_watched<'r, I, N, E, X, F>(
    storage: slot::Vacant<'r, signal::Receiver>,
    values: worker::Builder<I, E, X>,
    notify: N,
) -> Result<(), execute::Error<'r, N::Error, X, F>>
where
    I: Send,
    N: watch::Notify,
    E: worker::Entry<I, X>,
    X: Send,
{
    signal::Source::scope(storage, move |signal| {
        let control = control::Control::signal(signal);
        worker::scope(values, |running| {
            let count = running.count();
            let outcome = control.watch(count, notify, &running);
            let stopped = running.stop();
            let outcome = outcome.and_then(|clock| match clock {
                Some(clock) => control::drain(&stopped, count, clock)
                    .map(|()| bus::Readiness::Required),
                None => Ok(bus::Readiness::Cancelled),
            });
            match outcome {
                Ok(readiness) => stopped.clean(readiness),
                Err(error) => Err(stopped.fail(error)),
            }
        })
    })
    .map_err(execute::Error::from)
}

struct Input<I> {
    source: I,
    required: NonZeroUsize,
}

impl<I: ExactSizeIterator> Input<I> {
    fn new<S, F>(source: I, required: NonZeroUsize) -> Result<Self, execute::Cause<S, F>> {
        let actual = source.len();
        if actual != required.get() {
            return Err(execute::Cause::Config(config::Error::ResourceCount {
                actual,
                required: required.get(),
            }));
        }
        Ok(Self { source, required })
    }

    fn next<S, F>(&mut self, yielded: usize) -> Result<I::Item, execute::Cause<S, F>> {
        self.source.next().ok_or(execute::Cause::Config(config::Error::ResourceIterator {
            yielded,
            required: self.required.get(),
        }))
    }

    fn finish<S, F>(&mut self) -> Result<(), execute::Cause<S, F>> {
        if self.source.next().is_some() {
            return Err(execute::Cause::Config(config::Error::ResourceIterator {
                yielded: self.required.get().saturating_add(1),
                required: self.required.get(),
            }));
        }
        Ok(())
    }
}
