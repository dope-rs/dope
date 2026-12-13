mod client;

use dope_core::executor::{self, Build as _, session::PROPAGATE};
use dope_test::harness::scenario::process::{Child, Entry};
use std::{array, cell, convert::Infallible, iter, ptr, rc::Rc, time};

use dope_core::{
    dope_sys::thread::affinity,
    driver::{life::domain, result::Refused},
    platform::affinity::Cpu,
};
use dope_manifold::app::creation;
use dope_runtime::process::{self, control};
use dope_test::harness::{Executor, scenario::Signal};
use dope_test::{alloc::Tracker, dst::Worker, reclaim::Events};
use o3::{alloc, depot::capacity};
use process::failure::{bus, config, create, execute};

use crate::common::{
    fork::{Owner, Probe, Rejected},
    process::{Cancellation, ClosedWatch, Input, Resources, Watch},
    runtime::{
        executor::storage::{Failing, Failure},
        topology,
    },
    scenario::{app::Empty, rt::QUIC},
    turns::{Case, Step, Trial},
};

pub(crate) struct Scenario;

impl Entry for Scenario {
    extern "C" fn run() {
        seeded_lifecycle();
        reports_startup_failure();
        let mut found = match Cpu::current() {
            Ok(cpus) => cpus,
            Err(affinity::Error::DiscoveryUnsupported) => return,
            Err(cause) => panic!("CPU discovery: {cause:?}"),
        };
        let cpus @ [first, second, _] =
            array::from_fn(|_| found.next().expect("three available CPUs"));
        let pair = [first, second];
        admits_workers(pair);
        rejects_invalid_iterator(pair);
        moves_one_worker(first);
        orders_replicas(cpus);
        cancel_gated_startup(first);
        workers_shutdown(pair);
        terminal_failure(pair);
        companion_failures(cpus);
    }
}

fn admits_workers(cpus: [Cpu; 2]) {
    let cpu = cpus[0];
    let result = process::Runtime::pinned([cpu, cpu]);
    assert!(matches!(
        result,
        Err(create::Error::Config(config::Error::DuplicateCpu(actual))) if actual == cpu
    ));
    let mut items = cpus.into_iter();
    assert!(process::Runtime::pinned(iter::from_fn(|| items.next())).is_ok());
    let result = process::Runtime::pinned(iter::repeat(cpu));
    assert!(matches!(
        result,
        Err(create::Error::Allocation(alloc::Error::Overflow))
    ));
    let result = Tracker::fail_after(0, || process::Runtime::pinned(cpus));
    assert!(matches!(
        result,
        Err(create::Error::Allocation(alloc::Error::Exhausted))
    ));
    for count in [1, 2] {
        let process = process::Runtime::pinned(cpus).expect("two CPU topology fits");
        let mapped = cell::Cell::new(0);
        let items = (0..count).inspect(|_| mapped.set(mapped.get() + 1));
        let result = Tracker::fail_after(0, || process.run(items, |_, _| Err(())));
        let fault = result.err().and_then(|error| error.faults().next());
        match fault {
            Some(execute::Fault::Control(execute::Cause::ResourceCount { actual, required })) => {
                assert_eq!((count, actual, required.get()), (1, 1, 2));
            }
            Some(execute::Fault::Control(execute::Cause::Allocation(alloc::Error::Exhausted))) => {
                assert_eq!(count, 2);
            }
            _ => panic!("worker admission"),
        }
        assert_eq!(mapped.get(), 0);
    }
}

fn reports_startup_failure() {
    for (reserve, open) in [(true, true), (false, true), (true, false)] {
        let (main, worker) = control::Main::try_pair().expect("lifecycle pair");
        let main = open.then_some(main);
        let outcome = worker.run(|source| {
            if reserve {
                Tracker::fail_after(0, || {
                    let mut place = domain::Place::default();
                    assert!(matches!(
                        source.try_build(topology::PROFILE_CONFIG, &mut place),
                        Err(executor::Error::Refused(Refused::Allocation(
                            alloc::Error::Exhausted
                        )))
                    ));
                });
            } else {
                let borrowed = cell::Cell::new(7);
                let local = Rc::new(());
                let identity = Rc::as_ptr(&local);
                let plan = Failing {
                    capacity: capacity::Count::new(1),
                    borrowed: &borrowed,
                    local,
                };
                let mut reported = Events::default();
                let mut place = domain::Place::default();
                let native = source
                    .try_build(topology::PROFILE_CONFIG, &mut place)
                    .unwrap_or_else(|error| panic!("{:?}", error.kind()));
                let result = native.try_run(plan, (), |(), _, _, _: &mut (), _| (), &mut reported);
                assert!(matches!(
                    &result,
                    Err(domain::Error::Storage(domain::Rejected {
                        cause: Failure {
                            cause: creation::Error::Allocation(alloc::Error::Exhausted),
                            borrowed: actual,
                            local,
                        },
                        ..
                    })) if ptr::eq(*actual, &borrowed)
                        && actual.get() == 7
                        && Rc::as_ptr(local) == identity
                        && Rc::strong_count(local) == 1
                ));
                reported.assert_empty();
            }
            let Some(main) = &main else {
                return Err(Rejected(1));
            };
            assert!(matches!(
                main.wait_ready(time::Duration::ZERO),
                Err(control::WaitError::Event(bus::Event::Failed))
            ));
            Ok(())
        });
        assert!(matches!(
            (open, outcome),
            (
                true,
                control::Outcome::Failed {
                    output: Ok(()),
                    report: bus::Report::Clean,
                }
            ) | (
                false,
                control::Outcome::Failed {
                    output: Err(Rejected(1)),
                    report: bus::Report::Failed(bus::Fault {
                        event: bus::Event::Failed,
                        failure: bus::Write::Syscall(_),
                        ..
                    }),
                }
            )
        ));
    }
}

fn rejects_invalid_iterator(cpus: [Cpu; 2]) {
    for actual in [0, 1, 3, usize::MAX] {
        let mut dropped = [Some(0); 3];
        let mapped = cell::Cell::new(0);
        let process = process::Runtime::pinned(cpus).expect("two CPUs");
        let result = process.run(
            Resources {
                values: 0..actual,
                declared: 2,
            }
            .zip(dropped.iter_mut())
            .map(|(ordinal, dropped)| {
                assert_eq!(ordinal, mapped.get());
                mapped.set(mapped.get() + 1);
                Input(dropped)
            }),
            |_, _| Err(()),
        );
        assert!(matches!(
            result.err().and_then(|error| error.faults().next()),
            Some(execute::Fault::Control(execute::Cause::ResourceIterator { yielded, required }))
                if yielded == actual.min(3) && required.get() == 2
        ));
        assert_eq!(mapped.get(), actual.min(3));
        assert_eq!(
            dropped.iter().filter(|count| **count == Some(1)).count(),
            mapped.get(),
            "release every yielded input before returning",
        );
    }
}

fn moves_one_worker(cpu: Cpu) {
    let process = process::Runtime::pinned([cpu]).expect("one CPU");
    let mut dropped = Some(0);
    let copies = cell::Cell::new(0);
    let mut spare = Some(0);
    let result = process.fork_gated(
        (
            Owner {
                drops: &mut dropped,
                value: 41,
            },
            Probe::Single(&copies),
        ),
        [(&mut spare, 1)],
        |_: Owner<'_>, _, _| Err(Rejected(0)),
        ClosedWatch,
    );
    assert_eq!(copies.get(), 0);
    assert_eq!(dropped, Some(1));
    assert_eq!(
        result
            .err()
            .into_iter()
            .flat_map(execute::Error::faults)
            .filter(|fault| matches!(
                fault,
                execute::Fault::Worker(execute::Worker::Entry {
                    source: Rejected(0),
                    ..
                })
            ))
            .count(),
        1
    );
}

fn orders_replicas(cpus: [Cpu; 3]) {
    for failure in [false, true] {
        let process = process::Runtime::pinned(cpus).expect("three CPUs");
        let mut original = Some(0);
        let mut replicas = [Some(0); 3];
        let calls = cell::Cell::new(0);
        let probe = if failure {
            Probe::Failing(&calls)
        } else {
            Probe::Ordered(&calls)
        };
        let result = process.fork_gated(
            (
                Owner {
                    drops: &mut original,
                    value: 41,
                },
                probe,
            ),
            replicas.iter_mut().zip([1, 2, 3]),
            |owner: Owner<'_>, context, _| Err((context.cpu(), owner.value)),
            ClosedWatch,
        );
        assert_eq!(original, Some(1));
        let mut faults = result.err().expect("fork failure").faults();
        if failure {
            assert!(matches!(
                faults.next(),
                Some(execute::Fault::Control(execute::Cause::Replica {
                    cpu, cause: Rejected(43),
                })) if cpu == cpus[1]
            ));
            assert!(faults.next().is_none());
            assert_eq!(calls.get(), 0);
            assert_eq!(replicas, [Some(1), Some(0), Some(0)]);
        } else {
            assert_eq!(replicas, [Some(1), Some(1), Some(0)]);
            let entries = faults.filter_map(|fault| match fault {
                execute::Fault::Worker(execute::Worker::Entry { source, .. }) => Some(source),
                _ => None,
            });
            assert!(entries.eq(cpus.into_iter().zip([42, 43, 44])));
        }
    }
}

fn workers_shutdown(cpus: [Cpu; 2]) {
    for (count, installs, pulse) in [(1, 3, false), (1, 3, true), (2, 0, false)] {
        let runtime =
            process::Runtime::pinned(cpus[..count].iter().copied()).expect("process workers");
        let result = runtime.watch_gated(
            iter::repeat_n((), count),
            |(), context, gate| {
                let mut reported = Events::default();
                let request = Executor(context, QUIC)
                    .try_run(&mut reported, |core, _: &mut (), _| {
                        for _ in 0..installs {
                            PROPAGATE
                                .run(core, Empty {}, (), |_| ())
                                .expect("repeated installation");
                        }
                        let result = PROPAGATE.run(core, Empty {}, (), |app| {
                            let drain = gate.open().expect("worker gate");
                            let request = app.run(()).expect("worker shutdown");
                            drain.finish().expect("worker drain");
                            request
                        });
                        result.unwrap_or_else(|error| panic!("worker session: {:?}", error.cause()))
                    })
                    .expect("worker teardown");
                reported.assert_empty();
                Ok::<_, Infallible>(request)
            },
            Watch::new(pulse),
        );
        assert!(
            result.is_ok(),
            "process shutdown, workers {count}, installs {installs}, pulse {pulse}: {result:?}"
        );
    }
}

fn terminal_failure(cpus: [Cpu; 2]) {
    for (early, explicit, signal) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (false, true, true),
    ] {
        let failed = cpus[usize::from(early)];
        let mut retired = [false; 2];
        let workers = cpus.into_iter().zip(&mut retired);
        let runtime = process::Runtime::pinned(cpus).expect("two process workers");
        let mut faults = runtime
            .run(workers, |(cpu, retired), context| {
                assert_eq!(context.cpu(), cpu);
                if early && cpu == failed {
                    return Err(None);
                }
                let terminal = context.terminal();
                if signal && cpu == failed {
                    Signal::Terminate
                        .try_send()
                        .expect("pre-install termination");
                }
                let mut reported = Events::default();
                let request = Executor(context, QUIC)
                    .try_run(&mut reported, |core, _: &mut (), _| {
                        let result = PROPAGATE.run(core, Empty {}, (), |app| {
                            if cpu == failed {
                                if !explicit {
                                    return Err(None);
                                }
                                let error = terminal.fail();
                                let request = app.run(()).expect("worker shutdown");
                                if signal {
                                    assert!(matches!(error, Ok(bus::Event::Failed)));
                                    Ok(request)
                                } else {
                                    Err(Some(error))
                                }
                            } else {
                                Ok(app.run(()).expect("companion shutdown"))
                            }
                        });
                        result.unwrap_or_else(|error| panic!("worker session: {:?}", error.cause()))
                    })
                    .expect("worker teardown");
                reported.assert_empty();
                *retired = true;
                request
            })
            .err()
            .expect("reported entry failure")
            .faults();
        assert_eq!(retired, [true, !early]);
        if signal {
            assert!(matches!(
                faults.next(),
                Some(execute::Fault::Worker(execute::Worker::Failed { cpu, handoff: None }))
                    if cpu == failed
            ));
        } else {
            assert!(matches!(
                faults.next(),
                Some(execute::Fault::Control(execute::Cause::WorkerFailed { cpu })) if cpu == failed
            ));
            assert!(matches!(
                faults.next(),
                Some(execute::Fault::Worker(execute::Worker::Entry {
                    cpu,
                    source,
                    bus: bus::Report::Clean,
                    handoff: None,
                })) if cpu == failed && source == explicit.then_some(Ok(bus::Event::Failed))
            ));
        }
        assert!(faults.next().is_none());
    }
}

fn companion_failures(cpus: [Cpu; 3]) {
    let runtime = process::Runtime::pinned(cpus).expect("three process workers");
    let mut drops = [Some(0); 3];
    let result = runtime.run(drops.iter_mut().map(Input), |input, context| {
        let cpu = context.cpu();
        if cpu != cpus[2] {
            return Err((cpu, input));
        }
        let mut reported = Events::default();
        let request = Executor(context, QUIC)
            .try_run(&mut reported, |core, _: &mut (), _| {
                PROPAGATE
                    .run(core, Empty {}, (), |app| {
                        app.run(()).expect("companion shutdown")
                    })
                    .unwrap_or_else(|error| panic!("companion session: {:?}", error.cause()))
            })
            .expect("companion teardown");
        reported.assert_empty();
        Ok(request)
    });
    let mut faults = result.err().expect("both failed companions").faults();
    assert!(matches!(
        faults.next(),
        Some(execute::Fault::Control(execute::Cause::WorkerFailed { cpu }))
            if cpu == cpus[0] || cpu == cpus[1]
    ));
    for expected in [cpus[0], cpus[1]] {
        assert!(matches!(
            faults.next(),
            Some(execute::Fault::Worker(execute::Worker::Entry {
                cpu,
                source: (source, input),
                bus: bus::Report::Clean,
                handoff: None,
            })) if cpu == expected && source == cpu && *input.0 == Some(0)
        ));
    }
    assert!(faults.next().is_none());
    drop(faults);
    assert_eq!(drops, [Some(1); 3]);
}

fn cancel_gated_startup(cpu: Cpu) {
    for mode in [
        Cancellation::BeforeInstall,
        Cancellation::AfterInstall,
        Cancellation::ObserverFailure,
    ] {
        let runtime = process::Runtime::pinned([cpu]).expect("one process worker");
        let run = || {
            runtime.watch_gated(
                [mode],
                |mode, context, gate| {
                    if matches!(mode, Cancellation::BeforeInstall) {
                        Signal::Terminate
                            .try_send()
                            .expect("pre-install termination");
                    }
                    let mut reported = Events::default();
                    let request = Executor(context, topology::PROFILE_CONFIG)
                        .try_run(&mut reported, |core, _: &mut (), _| {
                            let result = PROPAGATE.run(core, Empty {}, (), |app| {
                                if matches!(mode, Cancellation::AfterInstall) {
                                    Signal::Terminate.try_send().expect("installed termination");
                                }
                                drop(gate);
                                app.run(()).expect("worker shutdown")
                            });
                            result.unwrap_or_else(|error| {
                                panic!("worker application: {:?}", error.cause())
                            })
                        })
                        .expect("worker teardown");
                    reported.assert_empty();
                    Ok::<_, Infallible>(request)
                },
                ClosedWatch,
            )
        };
        match mode {
            Cancellation::ObserverFailure => {
                let mut faults = Tracker::fail_after(2, run)
                    .err()
                    .map(|error| error.faults())
                    .expect("observer allocation");
                assert!(matches!(
                    faults.next(),
                    Some(execute::Fault::Control(execute::Cause::Allocation(
                        alloc::Error::Exhausted
                    )))
                ));
                assert!(faults.next().is_none());
            }
            _ => {
                let result = run();
                assert!(result.is_ok(), "startup cancellation {mode:?}: {result:?}");
            }
        }
    }
}

fn seeded_lifecycle() {
    let origin = time::Instant::now();
    for seed in [0, 5, 12] {
        for case in [
            Case::Before,
            Case::Exit,
            Case::Explicit,
            Case::Cleanup,
            Case::Signal,
            Case::Drain,
            Case::Held,
        ] {
            let a = observe_lifecycle(Trial::new(seed, origin, case), case);
            let b = observe_lifecycle(Trial::new(seed, origin, case), case);
            assert_eq!(a, b, "seed {seed}, scenario {case:?}");
        }
    }
}

fn observe_lifecycle(trial: Trial, case: Case) -> Vec<Step> {
    use Worker::{First, Second};
    use dope_core::Errno;
    use execute::{Cause, Fault};
    let mut faults = trial
        .run()
        .err()
        .into_iter()
        .flat_map(execute::Error::faults);
    match case {
        Case::Before | Case::Explicit | Case::Cleanup => {
            assert!(matches!(
                faults.next(),
                Some(Fault::Control(Cause::WorkerFailed { cpu: First }))
            ));
            if case == Case::Cleanup {
                assert!(matches!(
                    faults.next(),
                    Some(Fault::Stop(Errno::BAD_DESCRIPTOR))
                ));
            }
            match case {
                Case::Before => assert!(matches!(
                    faults.next(),
                    Some(Fault::Worker(execute::Worker::Entry {
                        cpu: First,
                        source: Case::Before,
                        bus: bus::Report::Clean,
                        handoff: None,
                    }))
                )),
                Case::Explicit => assert!(matches!(
                    faults.next(),
                    Some(Fault::Worker(execute::Worker::Failed {
                        cpu: First,
                        handoff: None
                    }))
                )),
                Case::Cleanup => {
                    assert!(matches!(
                        faults.next(),
                        Some(Fault::Worker(execute::Worker::Failed {
                            cpu: First,
                            handoff: Some(bus::Read::Stopped(Errno::BAD_DESCRIPTOR))
                        }))
                    ));
                    assert!(matches!(
                        faults.next(),
                        Some(Fault::Worker(execute::Worker::Bus {
                            cpu: Second,
                            source: execute::Bus::Write {
                                source: bus::Fault {
                                    event: bus::Event::Done,
                                    failure: bus::Write::Syscall(Errno::NO_BUFFER_SPACE),
                                    shutdown: Some(Errno::BAD_DESCRIPTOR)
                                },
                                handoff: None
                            }
                        }))
                    ));
                }
                _ => unreachable!("scenario"),
            }
        }
        Case::Exit => assert!(matches!(
            faults.next(),
            Some(Fault::Control(Cause::RuntimeEvent {
                cpu: First,
                event: bus::Event::Done
            }))
        )),
        Case::Signal | Case::Drain | Case::Held => {}
    }
    assert!(faults.next().is_none());
    let trace = trial.trace();
    assert!(trace.ends_with(&[
        Step::Join(First),
        Step::Join(Second),
        Step::Drop(First),
        Step::Drop(Second)
    ]));
    assert_eq!(
        trace.contains(&Step::Ready),
        !matches!(case, Case::Signal | Case::Before)
    );
    assert_eq!(
        trace.contains(&Step::Drain),
        matches!(case, Case::Drain | Case::Held)
    );
    assert_eq!(
        trace
            .iter()
            .filter(|step| matches!(step, Step::Pick(_, _, None)))
            .count(),
        if case == Case::Held { 3 } else { 0 }
    );
    trace
}

#[test]
fn lifecycle() {
    Child::try_main::<Scenario>("workers::lifecycle").expect("isolated process");
}
