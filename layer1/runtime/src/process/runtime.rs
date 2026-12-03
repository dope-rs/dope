use std::{
    convert::Infallible, iter, marker, mem, num::NonZeroUsize,
    ops::ControlFlow, os::fd::AsFd as _, time,
};

use dope_core::{
    Errno,
    dope_sys::thread::signal::Signal as _,
    executor::{Requested, drive::clock},
    platform::{affinity::{self, Binding, Cpu}, poll, signal, thread},
    random,
};
use o3::{alloc, alloc::VecExt as _, base::time::Positive};

use crate::{
    process::{
        self, STACK, control, control::Mode,
        failure::{
            bus::{self, Drain, DrainCause, Event, Read, Report, Shutdown, Startup, State},
            config, create, execute,
        },
        gate, watch,
    },
    random::{Namespace, derive_seed},
};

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
            alloc::VecExt::try_vacant(&mut tail)?.insert(cpu);
        }
        Ok(Self { head, tail })
    }

    pub fn count(&self) -> NonZeroUsize {
        NonZeroUsize::MIN.saturating_add(self.tail.len())
    }

    /// Runs workers whose application readiness is their executor-install edge.
    pub fn run<I, R, E, X>(self, items: R, entry: E) -> Result<(), execute::Error<Infallible, X>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        E: for<'run> Fn(
                I,
                process::Context<'run>,
            )
                -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, Plain(entry))?;
        signal::Source::scope(move |source| plain(values, source))
            .map_err(execute::Error::from)
    }

    /// Runs workers and supervises an explicit steady-state heartbeat.
    pub fn run_watched<I, R, N, E, X>(
        self,
        items: R,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<N::Error, X>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        N: watch::Notify,
        E: for<'run> Fn(
                I,
                process::Context<'run>,
            )
                -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, Plain(entry))?;
        run_watched(values, notify)
    }

    /// Runs gated workers and supervises an explicit steady-state heartbeat.
    pub fn watch_gated<I, R, N, E, X>(
        self,
        items: R,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<N::Error, X>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        N: watch::Notify,
        E: for<'run> Fn(
                I,
                process::Context<'run>,
                gate::Closed<'run>,
            )
                -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let values = self.prepare(items, Gated(entry))?;
        run_watched(values, notify)
    }

    /// Replicates prior inputs and moves the original owner into the final CPU.
    pub fn fork_gated<O, T, I, F, R, N, E, X>(
        self,
        owner: O,
        items: R,
        issue: impl Fn(&O, T) -> Result<I, F>,
        finish: impl FnOnce(O, T) -> I,
        entry: E,
        notify: N,
    ) -> Result<(), execute::Error<N::Error, X, F>>
    where
        R: IntoIterator<Item = T>,
        R::IntoIter: ExactSizeIterator,
        I: Send,
        N: watch::Notify,
        E: for<'run> Fn(
                I,
                process::Context<'run>,
                gate::Closed<'run>,
            )
                -> Result<Requested<process::Shutdown<'run>>, X>
            + Clone
            + Send,
        X: Send,
    {
        let count = self.count();
        let mut items = Input::new(items.into_iter(), count)?;
        let mut values =
            Builder::try_new(count.get()).map_err(execute::Cause::Allocation)?;
        let seed = random::Seed::acquire().map_err(execute::Cause::Entropy)?;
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
        run_watched(values, notify)
    }

    fn prepare<I, R, E, X, S>(
        self,
        items: R,
        entry: E,
    ) -> Result<Builder<I, E, X>, execute::Cause<S>>
    where
        R: IntoIterator<Item = I>,
        R::IntoIter: ExactSizeIterator,
        E: Entry<I, X>,
    {
        let count = self.count();
        let mut items = Input::new(items.into_iter(), count)?;
        let mut values = Builder::try_new(count.get())?;
        let seed = random::Seed::acquire().map_err(execute::Cause::Entropy)?;
        let cpus = iter::once(self.head).chain(self.tail);
        for (index, (cpu, entry)) in cpus.zip(iter::repeat_n(entry, count.get())).enumerate() {
            Task::push(&mut values, cpu, items.next(index)?, &seed, index, entry)?;
        }
        items.finish()?;
        Ok(values)
    }
}

fn run_watched<I, N, E, X, F>(
    values: Builder<I, E, X>,
    notify: N,
) -> Result<(), execute::Error<N::Error, X, F>>
where
    I: Send,
    N: watch::Notify,
    E: Entry<I, X>,
    X: Send,
{
    signal::Source::scope(move |source| watched(values, source, notify))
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
        self.source
            .next()
            .ok_or(execute::Cause::Config(config::Error::ResourceIterator {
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

type Builder<I, E, X> = thread::Builder<Task<I, E, X>, Output<X>, Parent>;
type Native<'a, I, E, X> = thread::Workers<'a, Task<I, E, X>, Output<X>, Parent>;

fn plain<I, E, X>(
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
            outcome.map(|()| control::Readiness::Required),
            stopped,
        )
    })
}

fn watched<I, N, E, X, F>(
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
            Ok(None) => Ok(control::Readiness::Cancelled),
            Ok(Some(mut clock)) => 'drain: {
                if stopped.is_some() {
                    break 'drain Ok(control::Readiness::Required);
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
                Ok(control::Readiness::Required)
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
    event: Result<Event, Read>,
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
struct Plain<E>(E);

#[derive(Clone)]
struct Gated<E>(E);

trait Entry<I, X>:
    Mode + Clone + Send
{
    fn run<'run>(
        self,
        input: I,
        context: process::Context<'run>,
    ) -> Result<Requested<process::Shutdown<'run>>, X>;
}

impl<I, E, X> Entry<I, X> for Plain<E>
where
    E: for<'run> Fn(
            I,
            process::Context<'run>,
        ) -> Result<Requested<process::Shutdown<'run>>, X>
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

enum Failure<X> {
    Affinity(affinity::Error),
    Entry(X),
}

struct Task<I, E, X> {
    cpu: affinity::Cpu,
    input: I,
    peer: control::Worker,
    seed: random::Seed,
    entry: E,
    output: marker::PhantomData<fn() -> X>,
}

struct Parent {
    main: Option<control::Main>,
    cpu: affinity::Cpu,
    handoff: Option<Read>,
}

type Output<X> = control::Outcome<(), Failure<X>>;

impl<I, E, X> Task<I, E, X> {
    fn push<S, F>(
        values: &mut Builder<I, E, X>,
        cpu: affinity::Cpu,
        input: I,
        seed: &random::Seed,
        index: usize,
        entry: E,
    ) -> Result<(), execute::Cause<S, F>> {
        let (main, peer) = control::Main::try_pair()
            .map_err(|source| execute::Cause::WorkerBus { cpu, source })?;
        values.try_push(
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

type Parents<'a, I, E, X> = &'a [thread::Slot<Task<I, E, X>, Output<X>, Parent>];
type Message = (Cpu, Result<bus::Event, bus::Read>);

struct Buses<'a, I, E, X, const SIGNAL: bool> {
    entries: poll::Set<'a>,
    parents: Parents<'a, I, E, X>,
}

fn main(parent: &Parent) -> &control::Main {
    // SAFETY: Buses retains every admitted Main; stop and handoff require
    // exclusive access to parents after this shared loan ends.
    unsafe { parent.main.as_slice().get_unchecked(0) }
}

impl<'a, I, E, X> Buses<'a, I, E, X, true> {
    /// # Safety
    /// Every parent retains its Main throughout this loan.
    unsafe fn running(
        signal: &'a signal::Source<'_>,
        parents: Parents<'a, I, E, X>,
    ) -> Result<Self, alloc::Error> {
        let entries = poll::Set::try_new(
            iter::once(signal.as_fd()),
            parents.iter().map(|slot| main(slot.parent()).as_fd()),
        )?;
        Ok(Self { entries, parents })
    }

    fn poll(&mut self, timeout: i32) -> Result<Option<ControlFlow<(), Message>>, Errno> {
        let Some(entry) = next(&mut self.entries, timeout)? else {
            return Ok(None);
        };
        if entry.index() == 0 {
            return Ok(Some(ControlFlow::Break(())));
        }
        Ok(Some(ControlFlow::Continue(receive::<I, E, X, true>(
            self.parents,
            entry,
        ))))
    }

    fn wait(mut self) -> Result<ControlFlow<(), Message>, Errno> {
        let index = loop {
            if let Some(entry) = next(&mut self.entries, -1)? {
                break entry.index();
            }
        };
        let Self { entries, parents } = self;
        drop(entries);
        if index == 0 {
            return Ok(ControlFlow::Break(()));
        }
        let parent = parent::<I, E, X, true>(parents, index);
        Ok(ControlFlow::Continue((parent.cpu, main(parent).recv())))
    }
}

impl<'a, I, E, X> Buses<'a, I, E, X, false> {
    /// # Safety
    /// Every successful stop restored a Main retained throughout this loan.
    unsafe fn stopped(parents: Parents<'a, I, E, X>) -> Result<Self, alloc::Error> {
        let entries = poll::Set::try_new(
            iter::empty(),
            parents.iter().map(|slot| main(slot.parent()).as_fd()),
        )?;
        Ok(Self { entries, parents })
    }

    fn poll(&mut self, timeout: i32) -> Result<Option<Message>, Errno> {
        Ok(next(&mut self.entries, timeout)?
            .map(|entry| receive::<I, E, X, false>(self.parents, entry)))
    }
}

fn next<'fd, 'poll>(
    entries: &'poll mut poll::Set<'fd>,
    timeout: i32,
) -> Result<Option<poll::Ready<'poll, 'fd>>, Errno> {
    match entries.poll(timeout) {
        Err(error) if error.is_intr() => Ok(None),
        result => result,
    }
}

fn receive<I, E, X, const SIGNAL: bool>(
    parents: Parents<'_, I, E, X>,
    entry: poll::Ready<'_, '_>,
) -> Message {
    let parent = parent::<I, E, X, SIGNAL>(parents, entry.index());
    let event = main(parent).recv();
    if !SIGNAL && matches!(event, Ok(bus::Event::Done)) {
        entry.retire();
    }
    (parent.cpu, event)
}

fn parent<'a, I, E, X, const SIGNAL: bool>(
    parents: Parents<'a, I, E, X>,
    index: usize,
) -> &'a Parent {
    // SAFETY: this exact Set was built from parents; its signal branch was
    // handled first, and retirement never changes registration indices.
    unsafe { parents.get_unchecked(index - usize::from(SIGNAL)) }.parent()
}

struct Clock<H> {
    heartbeat: H,
    period: Positive,
    next: time::Instant,
}

impl<H> Clock<H> {
    fn new<S, F>(beat: H) -> Result<Self, execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        let period = beat.period();
        let now = time::Instant::now();
        let next = clock::Range::try_add(now, period.get())
            .map_err(config::Error::HeartbeatDeadline)
            .map_err(execute::Cause::Config)?;
        Ok(Self {
            heartbeat: beat,
            period,
            next,
        })
    }

    fn timeout(&self) -> i32 {
        let left = self.next.saturating_duration_since(time::Instant::now());
        let whole = left.as_millis();
        let partial = u128::from(!left.subsec_nanos().is_multiple_of(1_000_000));
        (whole + partial).min(i32::MAX as u128) as i32
    }

    fn idle<S, F>(&mut self) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        if time::Instant::now() >= self.next {
            self.pulse(time::Instant::now())?;
        }
        Ok(())
    }

    fn draining<S, F>(&self) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        self.heartbeat
            .draining()
            .map_err(execute::Cause::WatchDrain)
    }

    fn pulse<S, F>(&mut self, now: time::Instant) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        let deadline = clock::Range::try_add(now, self.period.get())
            .map_err(config::Error::HeartbeatDeadline)
            .map_err(execute::Cause::Config)?;
        self.heartbeat.pulse().map_err(execute::Cause::WatchPulse)?;
        self.next = deadline;
        Ok(())
    }
}

const _: () = {
    assert!(
        mem::size_of::<Clock<()>>()
            == mem::size_of::<time::Duration>() + mem::size_of::<time::Instant>()
    );
};
