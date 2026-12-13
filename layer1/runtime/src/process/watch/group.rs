use crate::process::{
    control,
    failure::{bus, bus::Report, execute},
    watch::{self, Cohort, Endpoint, Failure, buses},
};
use dope_core::Errno;
use o3::{alloc, mem, mem::slot};

type ResultOf<'id, D, S, F> =
    Result<(), execute::Error<S, <D as Cohort<'id>>::Error, F, <D as Cohort<'id>>::Cpu>>;
type Stopped<'id> = Result<mem::raw::Cohort<'id>, (mem::raw::Survivors<'id>, Errno)>;

pub struct Group<'id, D: Cohort<'id>> {
    pub(in crate::process) group: D,
    failures: Vec<execute::Worker<D::Error, D::Cpu>>,
}

impl<'id, D: Cohort<'id>> Group<'id, D> {
    pub fn run<N: watch::Notify, F>(
        group: D,
        live: mem::raw::Cohort<'id>,
        notify: N,
    ) -> ResultOf<'id, D, N::Error, F> {
        let mut workers = Group::try_new(group).map_err(execute::Cause::Allocation)?;
        let observed = match workers.start() {
            Ok(()) => buses::observe(&mut workers.group, &live, notify),
            Err(error) => Err(error),
        };
        let stopped = workers.stop(live);
        let outcome = match (observed, &stopped) {
            (Err(error), _) => Err(error),
            (Ok(None), _) => Ok(control::Readiness::Cancelled),
            (Ok(Some(mut clock)), Ok(live)) => match workers.group.draining(live.members()) {
                Ok(mut buses) => buses::drain(&mut buses, &mut clock, D::GATED),
                Err(error) => Err(execute::Cause::Allocation(error)),
            },
            (Ok(Some(_clock)), Err(_)) => Ok(control::Readiness::Required),
        };
        workers.finish(outcome, stopped)
    }

    pub(in crate::process) fn try_new(group: D) -> Result<Self, alloc::Error> {
        let failures = alloc::Global.try_vec(group.capacity())?;
        Ok(Self { group, failures })
    }

    pub(in crate::process) fn start<S, F>(&mut self) -> Result<(), execute::Cause<S, F, D::Cpu>> {
        self.group
            .start()
            .map_err(|(cpu, source)| execute::Cause::WorkerSpawn { cpu, source })
    }

    pub(in crate::process) fn stop(&mut self, live: mem::raw::Cohort<'id>) -> Stopped<'id> {
        live.retain(self.group.ports(), |main, state| {
            let mut endpoint = D::port(main, state);
            if let Err(error) = endpoint.request() {
                endpoint.close(Some(bus::Read::Stopped(error)));
                return Err(error);
            }
            Ok(())
        })
    }

    fn close<'a>(
        ports: impl Iterator<
            Item = (
                slot::Occupied<'a, D::Main, (), slot::Tagged>,
                &'a mut D::State,
            ),
        >,
        ready: control::Readiness,
    ) where
        D::Main: 'a,
        D::State: 'a,
    {
        for (main, state) in ports {
            let mut endpoint = D::port(main.get(), state);
            let failure = handoff(&mut endpoint, ready, D::GATED);
            endpoint.close(failure);
            main.clear();
        }
    }

    pub(in crate::process) fn finish<S, F>(
        mut self,
        outcome: Result<control::Readiness, execute::Cause<S, F, D::Cpu>>,
        stopped: Stopped<'id>,
    ) -> ResultOf<'id, D, S, F> {
        let ready = outcome
            .as_ref()
            .copied()
            .unwrap_or(control::Readiness::Cancelled);
        let stopped = match stopped {
            Ok(live) => {
                Self::close(live.entries(self.group.ports()), ready);
                None
            }
            Err((mixed, error)) => {
                Self::close(mixed.entries(self.group.ports()), ready);
                Some(error)
            }
        };
        for (cpu, handoff, output) in self.group.join() {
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
            alloc::raw::Vacant::new(&mut self.failures).insert(failure);
        }
        match outcome {
            Ok(_) => execute::Error::finish(stopped, self.failures),
            Err(error) => Err(execute::Error::failed(error, stopped, self.failures)),
        }
    }
}

fn handoff(
    endpoint: &mut impl Endpoint,
    ready: control::Readiness,
    gated: bool,
) -> Option<bus::Read> {
    use bus::Event;

    let mut failure = None;
    let mut previous = None;
    loop {
        match endpoint.recv() {
            Err(bus::Read::Closed) => return failure,
            Ok(event) => {
                if failure.is_none() {
                    let valid = match (previous, event) {
                        (None, _) if gated => true,
                        (None, Event::Installed | Event::Done | Event::Failed) => true,
                        (None, Event::Ready | Event::Drain) => false,
                        (Some(Event::Installed), Event::Ready) => gated,
                        (Some(Event::Installed), Event::Done) => {
                            !gated || matches!(ready, control::Readiness::Cancelled)
                        }
                        (Some(Event::Installed), Event::Failed) => true,
                        (Some(Event::Installed), Event::Installed | Event::Drain) => false,
                        (Some(Event::Ready), Event::Drain | Event::Failed) => gated,
                        (Some(Event::Ready), Event::Installed | Event::Ready | Event::Done) => {
                            false
                        }
                        (Some(Event::Drain), Event::Done | Event::Failed) => gated,
                        (Some(Event::Drain), Event::Installed | Event::Ready | Event::Drain) => {
                            false
                        }
                        (Some(Event::Done | Event::Failed), _) => false,
                    };
                    if !valid {
                        failure = Some(bus::Read::Sequence(bus::Sequence {
                            gated,
                            previous,
                            event,
                        }));
                    }
                }
                previous = Some(event);
            }
            Err(source) => {
                let terminal = matches!(&source, bus::Read::Syscall(_));
                if failure.is_none() {
                    failure = Some(source);
                }
                if terminal {
                    return failure;
                }
            }
        }
    }
}

const _: () = {
    assert!(size_of::<Stopped<'static>>() == size_of::<Option<Errno>>());
    assert!(align_of::<Stopped<'static>>() == align_of::<Option<Errno>>());
};
