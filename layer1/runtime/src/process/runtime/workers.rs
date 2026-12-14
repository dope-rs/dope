use crate::process::{
    STACK, control,
    failure::{bus, execute},
    runtime::{
        Builder, Output,
        task::{Entry, Task},
    },
    watch::{self, Cohort, Endpoint, Group, Poll, buses},
};
use dope_core::{
    Backend, Errno,
    dope_sys::{
        io::poll,
        thread::{self, signal},
    },
    platform::affinity::Cpu,
};
use o3::{alloc, mem};
use std::{
    convert::Infallible,
    iter,
    num::NonZeroU32,
    ops::ControlFlow,
    os::fd::{AsFd as _, BorrowedFd},
};

type Native<'s, 'id, I, E, X> = thread::Workers<'s, Task<I, E, X>, Output<X>, Parent<'id>>;
type Worker<'id, I, E, X> = thread::Slot<Task<I, E, X>, Output<X>, Parent<'id>>;
type Message = (Cpu, Result<bus::Event, bus::Read>);
type Active = ControlFlow<Result<(), Errno>, Message>;

pub(super) struct Parent<'id> {
    main: mem::raw::Member<'id, control::Main>,
    cpu: Cpu,
    handoff: Option<bus::Read>,
}

impl<'id> Parent<'id> {
    pub(super) fn new(cpu: Cpu, main: mem::raw::Member<'id, control::Main>) -> Self {
        Self {
            main,
            cpu,
            handoff: None,
        }
    }

    fn receive(&self, live: mem::raw::Members<'_, 'id>) -> Message {
        (self.cpu, live.get(&self.main).recv())
    }
}

struct NativeGroup<'s, 'p, 'id, I, E, X> {
    native: Native<'s, 'id, I, E, X>,
    source: signal::Source<'p, Backend>,
}

struct Port<'a> {
    main: &'a control::Main,
    handoff: &'a mut Option<bus::Read>,
}

impl Endpoint for Port<'_> {
    fn request(&mut self) -> Result<(), Errno> {
        self.main.request()
    }

    fn recv(&mut self) -> Result<bus::Event, bus::Read> {
        self.main.recv()
    }

    fn close(self, failure: Option<bus::Read>) {
        *self.handoff = failure;
    }
}

impl<'id, I: Send, E: Entry<I, X>, X: Send> Cohort<'id> for NativeGroup<'_, '_, 'id, I, E, X> {
    type Main = control::Main;
    type State = Option<bus::Read>;
    type Cpu = Cpu;
    type Error = X;
    type Clock = Backend;
    const GATED: bool = E::GATED;

    fn clock(&self) -> Backend {
        Backend
    }

    fn capacity(&self) -> usize {
        self.native.entries().len()
    }

    fn start(&mut self) -> Result<(), (Cpu, thread::Error)> {
        self.native
            .start(STACK)
            .map_err(|(parent, error)| (parent.cpu, error))
    }

    fn active<'a>(
        &'a mut self,
        live: mem::raw::Members<'a, 'id>,
    ) -> Result<impl Poll<Active>, alloc::Error> {
        Ok((
            Buses::register([self.source.as_fd()], self.native.entries(), live)?,
            &self.source,
        ))
    }

    fn draining<'a>(
        &'a mut self,
        live: mem::raw::Members<'a, 'id>,
    ) -> Result<impl Poll<Message>, alloc::Error> {
        Buses::register([], self.native.entries(), live)
    }

    fn ports<'p>(
        &'p mut self,
    ) -> impl Iterator<
        Item = (
            &'p mut mem::raw::Member<'id, Self::Main>,
            &'p mut Self::State,
        ),
    >
    where
        'id: 'p,
    {
        self.native
            .parents_mut()
            .map(|parent| (&mut parent.main, &mut parent.handoff))
    }

    fn port<'a>(main: &'a Self::Main, state: &'a mut Self::State) -> impl Endpoint {
        Port {
            main,
            handoff: state,
        }
    }

    fn join(self) -> impl Iterator<Item = (Cpu, Option<bus::Read>, Output<X>)> {
        self.native
            .finish()
            .map(|(parent, output)| (parent.cpu, parent.handoff, output))
    }
}

impl<'id, I: Send, E: Entry<I, X>, X: Send> Group<'id, NativeGroup<'_, '_, 'id, I, E, X>> {
    fn wait(
        &mut self,
        live: &mem::raw::Cohort<'id>,
    ) -> Result<control::Readiness, execute::Cause<Infallible>> {
        self.start()?;
        let source = &self.group.source;
        Buses::register(
            [source.as_fd()],
            self.group.native.entries(),
            live.members(),
        )?
        .wait(source)?;
        Ok(control::Readiness::Required)
    }
}

pub(super) fn plain<I: Send, E: Entry<I, X>, X: Send>(
    values: Builder<'_, I, E, X>,
) -> Result<(), execute::Error<Infallible, X>> {
    signal::Source::scope(move |source| {
        values.tasks.scope(move |native| {
            let mut workers = Group::try_new(NativeGroup { native, source })
                .map_err(execute::Cause::Allocation)?;
            let outcome = workers.wait(&values.live);
            let stopped = workers.stop(values.live);
            workers.finish(outcome, stopped)
        })
    })
    .map_err(execute::Error::from)
}

pub(super) fn watched<I: Send, N: watch::Notify, E: Entry<I, X>, X: Send, F>(
    values: Builder<'_, I, E, X>,
    notify: N,
) -> Result<(), execute::Error<N::Error, X, F>> {
    signal::Source::scope(move |source| {
        values
            .tasks
            .scope(move |native| Group::run(NativeGroup { native, source }, values.live, notify))
    })
    .map_err(execute::Error::from)
}

struct Buses<'a, 'id, I, E, X, const PREFIX: usize> {
    entries: poll::Entries<'a>,
    parents: &'a [Worker<'id, I, E, X>],
    live: mem::raw::Members<'a, 'id>,
}

impl<'a, 'id, I, E, X, const PREFIX: usize> Buses<'a, 'id, I, E, X, PREFIX> {
    fn register(
        prefix: [BorrowedFd<'a>; PREFIX],
        parents: &'a [Worker<'id, I, E, X>],
        live: mem::raw::Members<'a, 'id>,
    ) -> Result<Self, alloc::Error> {
        let sources = parents
            .iter()
            .map(|slot| live.get(&slot.parent().main).as_fd());
        let sources = prefix.into_iter().chain(sources);
        let mut entries = alloc::Global.try_vec(sources.size_hint().0)?;
        entries.extend(sources.map(poll::Entry::readable));
        Ok(Self {
            entries: poll::Entries::try_new(entries)?,
            parents,
            live,
        })
    }
}

/// A pinned layout has one head and at most u16::MAX other distinct CPUs.
fn count(len: usize) -> NonZeroU32 {
    NonZeroU32::MIN.saturating_add(u32::from((len - 1) as u16))
}

impl<I, E, X> Poll<Active> for (Buses<'_, '_, I, E, X, 1>, &signal::Source<'_, Backend>) {
    fn workers(&self) -> NonZeroU32 {
        count(self.0.parents.len())
    }

    fn poll(&mut self, timeout: i32) -> Result<Option<Active>, Errno> {
        let owners = iter::once(None).chain(self.0.parents.iter().map(Some));
        let Some((_, parent)) = next(&mut self.0.entries, owners, timeout)? else {
            return Ok(None);
        };
        let Some(slot) = parent else {
            return Ok(Some(ControlFlow::Break(self.1.wait())));
        };
        Ok(Some(ControlFlow::Continue(
            slot.parent().receive(self.0.live),
        )))
    }
}

impl<I, E: Entry<I, X>, X> Buses<'_, '_, I, E, X, 1> {
    fn wait<S, F>(self, source: &signal::Source<'_, Backend>) -> Result<(), execute::Cause<S, F>> {
        let mut active = (self, source);
        if !buses::ready(&mut active, E::GATED)? {
            return Ok(());
        }
        loop {
            match active.poll(-1).map_err(execute::Cause::Poll)? {
                None => continue,
                Some(ControlFlow::Break(signal)) => {
                    return signal.map_err(execute::Cause::TerminationWait);
                }
                Some(ControlFlow::Continue((cpu, event))) => {
                    return Err(buses::unexpected(event, cpu));
                }
            }
        }
    }
}

impl<I, E, X> Poll<Message> for Buses<'_, '_, I, E, X, 0> {
    fn workers(&self) -> NonZeroU32 {
        count(self.parents.len())
    }

    fn poll(&mut self, timeout: i32) -> Result<Option<Message>, Errno> {
        let Some((entry, slot)) = next(&mut self.entries, self.parents, timeout)? else {
            return Ok(None);
        };
        let event = slot.parent().receive(self.live);
        if matches!(event.1, Ok(bus::Event::Done)) {
            entry.retire();
        }
        Ok(Some(event))
    }
}

fn next<'fd, 'poll, P>(
    entries: &'poll mut poll::Entries<'fd>,
    owners: impl IntoIterator<Item = P>,
    timeout: i32,
) -> Result<Option<(&'poll mut poll::Entry<'fd>, P)>, Errno> {
    match entries.wait::<Backend>(timeout) {
        Ok(Some(ready)) => Ok(ready.iter_mut().zip(owners).find(|item| item.0.is_ready())),
        Err(error) if !error.is_intr() => Err(error),
        _ => Ok(None),
    }
}
