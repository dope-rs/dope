use crate::process::{
    STACK, control,
    failure::{
        bus::{self, Drain, DrainCause, Event, Read, Shutdown, Startup},
        execute,
    },
    runtime::{
        Builder, Output,
        task::{self, Entry, Parent, Task},
    },
    watch,
};
use dope_core::{
    Backend, Errno,
    dope_sys::thread::signal,
    executor::drive::clock,
    platform::{affinity::Cpu, poll, thread},
};
use o3::{alloc, alloc::VecExt as _, base::time::Positive};
use std::{
    convert::Infallible, iter, mem, num::NonZeroU32, ops::ControlFlow, os::fd::AsFd as _, time,
};

pub(super) fn plain<I: Send, E: Entry<I, X>, X: Send>(
    values: Builder<I, E, X>,
) -> Result<(), execute::Error<Infallible, X>> {
    signal::Source::scope(move |source| {
        values.scope(move |mut values| {
            let failures =
                Vec::try_new(values.entries().len()).map_err(execute::Cause::Allocation)?;
            let outcome = match values.start(STACK) {
                Err((parent, source)) => Err(execute::Cause::WorkerSpawn {
                    cpu: parent.cpu,
                    source,
                }),
                Ok(()) => {
                    // SAFETY: successful start retains every initial Main endpoint.
                    match unsafe { Buses::running(&source, values.entries()) } {
                        Ok(buses) => buses.wait(&source),
                        Err(error) => Err(execute::Cause::Allocation(error)),
                    }
                }
            };
            let stopped = task::stop(&mut values);
            task::finish(
                values,
                failures,
                outcome.map(|()| control::Readiness::Required),
                stopped,
            )
        })
    })
    .map_err(execute::Error::from)
}

pub(super) fn watched<I: Send, N: watch::Notify, E: Entry<I, X>, X: Send, F>(
    values: Builder<I, E, X>,
    notify: N,
) -> Result<(), execute::Error<N::Error, X, F>> {
    signal::Source::scope(move |source| {
        values.scope(move |mut values| {
            let failures =
                Vec::try_new(values.entries().len()).map_err(execute::Cause::Allocation)?;
            let observed = match values.start(STACK) {
                Err((parent, source)) => Err(execute::Cause::WorkerSpawn {
                    cpu: parent.cpu,
                    source,
                }),
                Ok(()) => {
                    let notify = notify;
                    // SAFETY: successful start retains every initial Main endpoint.
                    match unsafe { Buses::running(&source, values.entries()) } {
                        Ok(buses) => buses.watch(&source, notify),
                        Err(error) => Err(execute::Cause::Allocation(error)),
                    }
                }
            };
            let stopped = task::stop(&mut values);
            let outcome = match observed {
                Err(error) => Err(error),
                Ok(None) => Ok(control::Readiness::Cancelled),
                Ok(Some(mut clock)) => {
                    if stopped.is_some() {
                        Ok(control::Readiness::Required)
                    } else {
                        // SAFETY: every successful stop restored its Main for this loan.
                        match unsafe { Buses::stopped(values.entries()) } {
                            Ok(mut buses) => buses.drain(&mut clock),
                            Err(error) => Err(execute::Cause::Allocation(error)),
                        }
                    }
                }
            };
            task::finish(values, failures, outcome, stopped)
        })
    })
    .map_err(execute::Error::from)
}

fn unexpected<S, F>(event: Result<Event, Read>, cpu: Cpu) -> execute::Cause<S, F> {
    match execute::Cause::received(event, cpu) {
        Err(error) => error,
        Ok(event) => execute::Cause::RuntimeEvent { cpu, event },
    }
}

type Message = (Cpu, Result<bus::Event, bus::Read>);
type Parents<'a, I, E, X> = &'a [thread::Slot<Task<I, E, X>, Output<X>, Parent>];

struct Buses<'a, I, E, X, const SIGNAL: bool> {
    entries: poll::Set<'a>,
    parents: Parents<'a, I, E, X>,
}

impl<I, E, X, const SIGNAL: bool> Buses<'_, I, E, X, SIGNAL> {
    fn workers(&self) -> NonZeroU32 {
        // A pinned layout has one head and at most u16::MAX other distinct CPUs.
        let others = (self.parents.len() - 1) as u16;
        NonZeroU32::MIN.saturating_add(u32::from(others))
    }
}

fn main(parent: &Parent) -> &control::Main {
    // SAFETY: Buses retains every admitted Main; stop and handoff require
    // exclusive access to parents after this shared loan ends.
    unsafe { parent.main.as_slice().get_unchecked(0) }
}

impl<'a, I, E: Entry<I, X>, X> Buses<'a, I, E, X, true> {
    /// # Safety
    /// Every parent retains its Main throughout this loan.
    unsafe fn running(
        signal: &'a signal::Source<'_, Backend>,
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

    fn ready<S, F>(
        &mut self,
        source: &signal::Source<'_, Backend>,
    ) -> Result<bool, execute::Cause<S, F>> {
        let count = self.parents.len();
        let mut installs = count;
        let mut ready = if E::GATED { count } else { 0 };
        while installs != 0 || ready != 0 {
            let (cpu, event) = match self.poll(-1).map_err(execute::Cause::Poll)? {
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
                    return Err(execute::Cause::StartupEvent(Startup {
                        cpu,
                        event,
                        workers: self.workers(),
                        installed: installs as u32,
                        ready: ready as u32,
                        gated: E::GATED,
                    }));
                }
            }
        }
        Ok(true)
    }

    fn wait<S, F>(
        mut self,
        source: &signal::Source<'_, Backend>,
    ) -> Result<(), execute::Cause<S, F>> {
        if !self.ready(source)? {
            return Ok(());
        }
        let (index, parents) = {
            let Self {
                mut entries,
                parents,
            } = self;
            let index = loop {
                if let Some(entry) = next(&mut entries, -1).map_err(execute::Cause::Poll)? {
                    break entry.index();
                }
            };
            (index, parents)
        };
        if index == 0 {
            return source.wait().map_err(execute::Cause::TerminationWait);
        }
        let parent = parent::<I, E, X, true>(parents, index);
        Err(unexpected(main(parent).recv(), parent.cpu))
    }

    fn watch<S, F, H: watch::Heartbeat<S>>(
        self,
        source: &signal::Source<'_, Backend>,
        notify: impl watch::Notify<Error = S, Heartbeat = H>,
    ) -> Result<Option<Clock<H>>, execute::Cause<S, F>> {
        let mut clock;
        {
            let mut buses = self;
            if !buses.ready(source)? {
                return Ok(None);
            }
            clock = Clock::new(notify.ready().map_err(execute::Cause::WatchReady)?)?;
            loop {
                match buses.poll(clock.timeout()).map_err(execute::Cause::Poll)? {
                    None => clock.idle()?,
                    Some(ControlFlow::Break(())) => {
                        source.wait().map_err(execute::Cause::TerminationWait)?;
                        break;
                    }
                    Some(ControlFlow::Continue((cpu, event))) => {
                        return Err(unexpected(event, cpu));
                    }
                }
            }
        }
        Ok(Some(clock))
    }
}

impl<'a, I, E: Entry<I, X>, X> Buses<'a, I, E, X, false> {
    /// # Safety
    /// Every successful stop restored a Main retained throughout this loan.
    unsafe fn stopped(parents: Parents<'a, I, E, X>) -> Result<Self, alloc::Error> {
        let entries = poll::Set::try_new(
            iter::empty(),
            parents.iter().map(|slot| main(slot.parent()).as_fd()),
        )?;
        Ok(Self { entries, parents })
    }

    fn event<S, F, H: watch::Heartbeat<S>>(
        &mut self,
        clock: &mut Clock<H>,
    ) -> Result<(Cpu, Event), execute::Cause<S, F>> {
        loop {
            if let Some(entry) =
                next(&mut self.entries, clock.timeout()).map_err(execute::Cause::Poll)?
            {
                let (cpu, event) = receive::<I, E, X, false>(self.parents, entry);
                return Ok((cpu, execute::Cause::received(event, cpu)?));
            }
            clock.idle()?;
        }
    }

    fn drain<S, F, H: watch::Heartbeat<S>>(
        &mut self,
        clock: &mut Clock<H>,
    ) -> Result<control::Readiness, execute::Cause<S, F>> {
        let count = self.parents.len();
        let mut drained = 0;
        let mut done = 0;
        while E::GATED && drained != count {
            let (cpu, event) = self.event(clock)?;
            match event {
                Event::Drain => drained += 1,
                Event::Done => done += 1,
                event => {
                    return Err(execute::Cause::Drain(Drain {
                        cause: DrainCause::Event { cpu, event },
                        workers: self.workers(),
                        drained: drained as u32,
                        done: done as u32,
                    }));
                }
            }
            if done == count && drained != count {
                return Err(execute::Cause::Drain(Drain {
                    cause: DrainCause::Order,
                    workers: self.workers(),
                    drained: drained as u32,
                    done: done as u32,
                }));
            }
        }
        clock
            .heartbeat
            .draining()
            .map_err(execute::Cause::WatchDrain)?;
        while done != count {
            let (cpu, event) = self.event(clock)?;
            match event {
                Event::Done => done += 1,
                event => {
                    return Err(execute::Cause::ShutdownEvent(Shutdown {
                        cpu,
                        event,
                        workers: self.workers(),
                        done: done as u32,
                    }));
                }
            }
        }
        Ok(control::Readiness::Required)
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
        let next =
            clock::Range::try_add(now, period.get()).map_err(execute::Cause::HeartbeatDeadline)?;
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

    fn pulse<S, F>(&mut self, now: time::Instant) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        let deadline = clock::Range::try_add(now, self.period.get())
            .map_err(execute::Cause::HeartbeatDeadline)?;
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
