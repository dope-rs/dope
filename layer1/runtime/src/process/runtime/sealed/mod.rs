mod raw;

use crate::process::{
    STACK, control,
    failure::{bus, bus::Report, execute},
    runtime::{
        Builder, Output, buses,
        task::{Entry, Failure, Task},
    },
    watch,
};
use dope_core::{
    Backend, Errno,
    dope_sys::thread::signal,
    platform::{affinity::Cpu, poll, thread},
};
use o3::{alloc, alloc::VecExt as _, mem};
use std::{
    convert::Infallible,
    num::NonZeroU32,
    ops::ControlFlow,
    os::fd::{AsFd as _, BorrowedFd},
};

type Native<'s, I, E, X> = thread::Workers<'s, Task<I, E, X>, Output<X>, Parent>;
type Parents<'a, I, E, X> = &'a [thread::Slot<Task<I, E, X>, Output<X>, Parent>];
type Message = (Cpu, Result<bus::Event, bus::Read>);

pub(super) struct Parent {
    main: mem::raw::Storage<control::Main>,
    cpu: Cpu,
    handoff: Option<bus::Read>,
}

impl Parent {
    pub(super) fn new(cpu: Cpu, main: control::Main) -> Self {
        Self {
            main: mem::raw::Storage::filled(main, ()),
            cpu,
            handoff: None,
        }
    }
}

struct Workers<'s, I, E, X> {
    native: Native<'s, I, E, X>,
    failures: Vec<execute::Worker<X>>,
}

impl<'s, I: Send, E: Entry<I, X>, X: Send> Workers<'s, I, E, X> {
    fn try_new(native: Native<'s, I, E, X>) -> Result<Self, alloc::Error> {
        let failures = Vec::try_new(native.entries().len())?;
        Ok(Self { native, failures })
    }

    fn start<S, F>(&mut self) -> Result<Parents<'_, I, E, X>, execute::Cause<S, F>> {
        self.native
            .start(STACK)
            .map_err(|(parent, source)| execute::Cause::WorkerSpawn {
                cpu: parent.cpu,
                source,
            })?;
        Ok(self.native.entries())
    }

    fn wait(
        &mut self,
        source: &signal::Source<'_, Backend>,
    ) -> Result<control::Readiness, execute::Cause<Infallible>> {
        let parents = self.start()?;
        Buses::register([source.as_fd()], parents)?.wait(source)?;
        Ok(control::Readiness::Required)
    }

    fn stop(&mut self) -> Option<Errno> {
        let mut first = None;
        for parent in self.native.parents_mut() {
            // SAFETY: this is the only stop, on the started prefix before handoff.
            let main = unsafe { parent.main.occupy() };
            if let Err(error) = main.get().request() {
                main.clear();
                parent.handoff = Some(bus::Read::Stopped(error));
                first.get_or_insert(error);
            }
        }
        first
    }

    fn finish<S, F>(
        mut self,
        outcome: Result<control::Readiness, execute::Cause<S, F>>,
        stopped: Option<Errno>,
    ) -> Result<(), execute::Error<S, X, F>> {
        let ready = outcome
            .as_ref()
            .copied()
            .unwrap_or(control::Readiness::Cancelled);
        for parent in self.native.parents_mut() {
            if let Some(main) = parent.main.occupied() {
                parent.handoff = main.get().handoff::<E>(ready);
                main.clear();
            }
        }
        for (parent, output) in self.native.finish() {
            let Parent { cpu, handoff, .. } = parent;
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
            // SAFETY: try_new reserved one report for every slot. A joined worker is yielded once.
            unsafe { alloc::raw::Vacant::new(&mut self.failures) }.insert(failure);
        }
        match outcome {
            Ok(_) => execute::Error::finish(stopped, self.failures),
            Err(error) => Err(execute::Error::failed(error, stopped, self.failures)),
        }
    }
}

pub(super) fn plain<I: Send, E: Entry<I, X>, X: Send>(
    values: Builder<I, E, X>,
) -> Result<(), execute::Error<Infallible, X>> {
    signal::Source::scope(move |source| {
        values.scope(move |native| {
            let mut workers = Workers::try_new(native).map_err(execute::Cause::Allocation)?;
            let outcome = workers.wait(&source);
            let stopped = workers.stop();
            workers.finish(outcome, stopped)
        })
    })
    .map_err(execute::Error::from)
}

pub(super) fn watched<I: Send, N: watch::Notify, E: Entry<I, X>, X: Send, F>(
    values: Builder<I, E, X>,
    notify: N,
) -> Result<(), execute::Error<N::Error, X, F>> {
    signal::Source::scope(move |source| {
        values.scope(move |native| {
            let mut workers = Workers::try_new(native).map_err(execute::Cause::Allocation)?;
            let observed = match workers.start() {
                Ok(parents) => {
                    let notify = notify;
                    match Buses::register([source.as_fd()], parents) {
                        Ok(buses) => buses::watch(buses, &source, notify),
                        Err(error) => Err(execute::Cause::Allocation(error)),
                    }
                }
                Err(error) => Err(error),
            };
            let stopped = workers.stop();
            let outcome = match observed {
                Err(error) => Err(error),
                Ok(None) => Ok(control::Readiness::Cancelled),
                Ok(Some(mut clock)) if stopped.is_none() => {
                    match Buses::register([], workers.native.entries()) {
                        Ok(mut buses) => buses::drain(&mut buses, &mut clock),
                        Err(error) => Err(execute::Cause::Allocation(error)),
                    }
                }
                Ok(Some(_clock)) => Ok(control::Readiness::Required),
            };
            workers.finish(outcome, stopped)
        })
    })
    .map_err(execute::Error::from)
}

pub(super) struct Buses<'a, I, E, X, const PREFIX: usize> {
    entries: poll::Set<'a>,
    parents: Parents<'a, I, E, X>,
}

impl<'a, I, E, X, const PREFIX: usize> Buses<'a, I, E, X, PREFIX> {
    fn register(
        prefix: [BorrowedFd<'a>; PREFIX],
        parents: Parents<'a, I, E, X>,
    ) -> Result<Self, alloc::Error> {
        let entries = poll::Set::try_new(
            prefix.into_iter(),
            // SAFETY: every parent still owns its endpoint at registration.
            parents
                .iter()
                .map(|slot| unsafe { slot.parent().main.project() }.as_fd()),
        )?;
        Ok(Self { entries, parents })
    }

    /// A pinned layout has one head and at most u16::MAX other distinct CPUs.
    pub(super) fn workers(&self) -> NonZeroU32 {
        NonZeroU32::MIN.saturating_add(u32::from((self.parents.len() - 1) as u16))
    }
}

impl<I, E: Entry<I, X>, X> Buses<'_, I, E, X, 1> {
    pub(super) fn poll(&mut self, timeout: i32) -> Result<Option<ControlFlow<(), Message>>, Errno> {
        let Some(entry) = next(&mut self.entries, timeout)? else {
            return Ok(None);
        };
        if entry.index() == 0 {
            return Ok(Some(ControlFlow::Break(())));
        }
        Ok(Some(ControlFlow::Continue(receive::<I, E, X, 1>(
            self.parents,
            entry,
        ))))
    }

    fn wait<S, F>(
        mut self,
        source: &signal::Source<'_, Backend>,
    ) -> Result<(), execute::Cause<S, F>> {
        if !buses::ready(&mut self, source)? {
            return Ok(());
        }
        let Self { entries, parents } = self;
        let index = {
            let mut entries = entries;
            loop {
                if let Some(entry) = next(&mut entries, -1).map_err(execute::Cause::Poll)? {
                    break entry.index();
                }
            }
        };
        if index == 0 {
            return source.wait().map_err(execute::Cause::TerminationWait);
        }
        // SAFETY: the signal occupied the first slot. Every other index identifies a live parent.
        let (cpu, event) = unsafe { raw::receive(parents, index - 1) };
        Err(buses::unexpected(event, cpu))
    }
}

impl<I, E, X> Buses<'_, I, E, X, 0> {
    pub(super) fn poll(&mut self, timeout: i32) -> Result<Option<Message>, Errno> {
        Ok(next(&mut self.entries, timeout)?
            .map(|entry| receive::<I, E, X, 0>(self.parents, entry)))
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

fn receive<I, E, X, const PREFIX: usize>(
    parents: Parents<'_, I, E, X>,
    entry: poll::Ready<'_, '_>,
) -> Message {
    // SAFETY: this set retains the same parents in order after its fixed prefix.
    // The signal branch is already handled, and retirement preserves every index.
    let message = unsafe { raw::receive(parents, entry.index() - PREFIX) };
    if PREFIX == 0 && matches!(message.1, Ok(bus::Event::Done)) {
        entry.retire();
    }
    message
}
