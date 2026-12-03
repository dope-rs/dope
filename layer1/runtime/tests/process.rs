use dope_core::executor::{self, Build as _, session::Session};
pub mod common;
use std::{cell, convert::Infallible, iter, rc::Rc, time};

use dope_core::{
    Backend,
    dope_sys::io::fd::Fd,
    driver::{
        life::{creation, domain},
        result::CreateError,
    },
    platform::affinity::Cpu,
};
use dope_runtime::process::{self, control};
use dope_test::alloc::Tracker;
use o3::{alloc, depot::capacity};
use process::failure::{bus, config, create, execute};

use crate::common::{
    fork::{Owner, Rejected},
    process::{Cancellation, ClosedWatch, Cpus as _, Input, Report, Resources, Watch},
    runtime::{executor::storage::Collision, topology},
    scenario::{app::Empty, rt::Configured},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn main() {
    rejects_partial_workers();
    rejects_duplicate_cpus();
    accepts_unbounded_hint();
    rejects_huge_reservation();
    reports_alloc_failure();
    reports_startup_failure();
    preserves_nofile_limit();
    rejects_invalid_iterator();
    moves_one_worker();
    orders_replicas();
    retains_replica_failure();
    cancel_gated_startup();
    workers_shutdown();
    terminal_failure();
}

fn rejects_partial_workers() {
    let [first, second] = <[Cpu; 2]>::try_current().expect("required available CPUs");
    let process = process::Runtime::pinned([first, second]).expect("two distinct CPUs");
    let mapped = cell::Cell::new(0);
    let result = process.run(
        [()].into_iter().map(|()| mapped.set(mapped.get() + 1)),
        |(), _| Err(()),
    );
    assert!(matches!(
        result.err().and_then(|error| error.faults().next()),
        Some(execute::Fault::Control(execute::Cause::Config(
            config::Error::ResourceCount {
                actual: 1,
                required: 2,
            }
        )))
    ));
    assert_eq!(mapped.get(), 0);
}
fn rejects_duplicate_cpus() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPUs");
    let result = process::Runtime::pinned([cpu, cpu]);
    assert!(matches!(
        result,
        Err(create::Error::Config(config::Error::DuplicateCpu(actual))) if actual == cpu
    ));
}

fn accepts_unbounded_hint() {
    let [first, second] = <[Cpu; 2]>::try_current().expect("required available CPUs");
    let mut cpus = [first, second].into_iter();
    let cpus = iter::from_fn(move || cpus.next());
    assert!(process::Runtime::pinned(cpus).is_ok());
}

fn rejects_huge_reservation() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPUs");
    let result = process::Runtime::pinned(iter::repeat(cpu));
    assert!(matches!(
        result,
        Err(create::Error::Allocation(alloc::Error::Overflow))
    ));
}

fn reports_alloc_failure() {
    let cpus = <[Cpu; 2]>::try_current().expect("required available CPUs");
    let result = Tracker::fail_after(0, || process::Runtime::pinned(cpus));
    assert!(matches!(
        result,
        Err(create::Error::Allocation(alloc::Error::Exhausted))
    ));
    let process = process::Runtime::pinned(cpus).expect("two CPU topology fits");
    let mapped = cell::Cell::new(0);
    let result = Tracker::fail_after(0, || {
        process.run(
            [1_u64, 2].into_iter().map(|input| {
                mapped.set(mapped.get() + 1);
                input
            }),
            |_, _| Err(()),
        )
    });
    assert!(matches!(
        result.err().and_then(|error| error.faults().next()),
        Some(execute::Fault::Control(execute::Cause::Allocation(
            alloc::Error::Exhausted
        )))
    ));
    assert_eq!(mapped.get(), 0);
}
fn reports_startup_failure() {
    for reserve in [true, false] {
        let (main, worker) = control::Main::try_pair().expect("lifecycle pair");
        let outcome = worker.run(|source| {
            if reserve {
                let result = Tracker::fail_after(0, || source.try_build(topology::PROFILE_CONFIG));
                assert!(matches!(
                    result,
                    Err(executor::Error::Driver(CreateError::Allocation(
                        alloc::Error::Exhausted
                    )))
                ));
            } else {
                let borrowed = cell::Cell::new(7);
                let plan = Collision {
                    capacity: capacity::Count::new(1),
                    borrowed: &borrowed,
                    local: Rc::new(()),
                };
                let mut reported = Report(None);
                let result = source.try_run(
                    topology::PROFILE_CONFIG,
                    plan,
                    (),
                    &mut reported,
                    |_, _, _| (),
                );
                assert!(matches!(
                    result,
                    Err(creation::Error::Domain(domain::Error::Storage(_)))
                ));
                assert!(reported.0.is_none(), "native reclamation: {:?}", reported.0);
            }
            assert!(matches!(
                main.wait_ready(time::Duration::ZERO),
                Err(control::WaitError::Event(bus::Event::Failed))
            ));
            Ok::<_, Infallible>(())
        });
        assert!(matches!(
            outcome,
            control::Outcome::Failed {
                output: Ok(()),
                report: bus::Report::Clean,
            }
        ));
    }
}

fn preserves_nofile_limit() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPU");
    let before = Backend::try_limit().expect("query open-file limit");
    assert!(process::Runtime::pinned([cpu]).is_ok());
    assert_eq!(Backend::try_limit().expect("query open-file limit"), before);
}

fn rejects_invalid_iterator() {
    let cpus = <[Cpu; 2]>::try_current().expect("required available CPUs");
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
            Some(execute::Fault::Control(execute::Cause::Config(
                config::Error::ResourceIterator { yielded, required: 2 }
            ))) if yielded == actual.min(3)
        ));
        assert_eq!(mapped.get(), actual.min(3));
        assert_eq!(
            dropped.iter().filter(|count| **count == Some(1)).count(),
            mapped.get(),
            "release every yielded input before returning",
        );
    }
}
fn moves_one_worker() {
    let cpus = <[Cpu; 1]>::try_current().expect("required available CPUs");
    let process = process::Runtime::pinned(cpus).expect("one CPU");
    let mut dropped = Some(0);
    let copies = cell::Cell::new(0);
    let result = process.fork_gated(
        Owner {
            drops: &mut dropped,
            value: 41,
        },
        [1],
        |_, _| {
            copies.set(copies.get() + 1);
            Err::<Owner<'_>, _>(Rejected(1))
        },
        |mut owner, value| {
            owner.value += value;
            assert_eq!(owner.value, 42);
            owner
        },
        |_, _, _| Err(Rejected(0)),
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

fn orders_replicas() {
    let cpus = <[Cpu; 3]>::try_current().expect("required available CPUs");
    let process = process::Runtime::pinned(cpus).expect("three CPUs");
    let mut original = Some(0);
    let mut replicas = [Some(0); 3];
    let copies = cell::Cell::new(0);
    let result = process.fork_gated(
        Owner {
            drops: &mut original,
            value: 41,
        },
        replicas.iter_mut().zip([1, 2, 3]),
        |owner, (drops, value)| {
            copies.set(copies.get() + 1);
            assert_eq!(value, copies.get());
            Ok::<_, Rejected>(Owner {
                drops,
                value: owner.value + value,
            })
        },
        |mut owner, (_, value)| {
            assert_eq!(copies.get(), 2);
            assert_eq!(value, 3);
            owner.value += value;
            owner
        },
        |_, _, _| Err(Rejected(0)),
        ClosedWatch,
    );
    assert_eq!(original, Some(1));
    assert_eq!(replicas, [Some(1), Some(1), Some(0)]);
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
        3
    );
}

fn retains_replica_failure() {
    let cpus = <[Cpu; 3]>::try_current().expect("required available CPUs");
    let process = process::Runtime::pinned(cpus).expect("three CPUs");
    let mut original = Some(0);
    let mut replicas = [Some(0); 3];
    let finished = cell::Cell::new(0);
    let result = process.fork_gated(
        Owner {
            drops: &mut original,
            value: 41,
        },
        replicas.iter_mut().zip([1, 2, 3]),
        |owner, (drops, value)| {
            if value == 2 {
                return Err(Rejected(owner.value + value));
            }
            Ok(Owner {
                drops,
                value: owner.value + value,
            })
        },
        |owner, _| {
            finished.set(finished.get() + 1);
            owner
        },
        |_, _, _| Err(Rejected(0)),
        ClosedWatch,
    );
    assert!(matches!(
        result.err().and_then(|error| error.faults().next()),
        Some(execute::Fault::Control(execute::Cause::Replica {
            cpu, cause: Rejected(43),
        })) if cpu == cpus[1]
    ));
    assert_eq!(finished.get(), 0);
    assert_eq!(original, Some(1));
    assert_eq!(replicas, [Some(1), Some(0), Some(0)]);
}

fn workers_shutdown() {
    let cpus = <[Cpu; 2]>::try_current().expect("two available worker CPUs");
    for (count, installs, pulse) in [(1, 3, false), (1, 3, true), (2, 0, false)] {
        let runtime =
            process::Runtime::pinned(cpus[..count].iter().copied()).expect("process workers");
        let result = runtime.watch_gated(
            iter::repeat_n((), count),
            |(), context, gate| {
                let mut reported = Report(None);
                let request = context.run(
                    Configured::quic::<2, 8>().config(),
                    (),
                    (),
                    &mut reported,
                    |_, _, core| {
                        for _ in 0..installs {
                            Session::run(core, Empty {}, |_| ()).expect("repeated installation");
                        }
                        let result = Session::run(core, Empty {}, |app| {
                            let drain = gate.open().expect("worker gate");
                            let request = app.run(()).expect("worker shutdown");
                            drain.finish().expect("worker drain");
                            request
                        });
                        result
                            .as_ref()
                            .map_err(|error| error.cause())
                            .expect("worker session");
                        result.ok().expect("validated session")
                    },
                    |result| result.expect("worker teardown"),
                );
                assert!(reported.0.is_none(), "native reclamation: {:?}", reported.0);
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

fn terminal_failure() {
    let cpus = <[Cpu; 2]>::try_current().expect("two available worker CPUs");
    let failed = cpus[0];
    for signal in [false, true] {
        let runtime = process::Runtime::pinned(cpus).expect("two process workers");
        let error = runtime
            .run(cpus, |cpu, context| {
                assert_eq!(context.cpu(), cpu);
                let terminal = context.terminal();
                if signal && cpu == failed {
                    Watch::try_term().expect("pre-install termination");
                }
                let mut reported = Report(None);
                let request = context.run(
                    Configured::quic::<2, 8>().config(),
                    (),
                    (),
                    &mut reported,
                    |_, _, core| {
                        let result = Session::run(core, Empty {}, |app| {
                            if cpu == failed {
                                let error = terminal.fail();
                                let request = app.run(()).expect("worker shutdown");
                                if signal {
                                    assert!(matches!(error, Ok(bus::Event::Failed)));
                                    Ok(request)
                                } else {
                                    Err(error)
                                }
                            } else {
                                Ok(app.run(()).expect("companion shutdown"))
                            }
                        });
                        result
                            .as_ref()
                            .map_err(|error| error.cause())
                            .expect("worker session");
                        result.ok().expect("validated session")
                    },
                    |result| result.expect("worker teardown"),
                );
                assert!(reported.0.is_none(), "native reclamation: {:?}", reported.0);
                request
            })
            .err()
            .expect("reported entry failure");
        let faults: Vec<_> = error.faults().collect();
        if signal {
            assert!(matches!(
                faults.as_slice(),
                [execute::Fault::Worker(execute::Worker::Failed { cpu, handoff: None })]
                    if *cpu == failed
            ));
        } else {
            assert_eq!(faults.len(), 2);
            assert!(faults.iter().any(|fault| matches!(
                fault,
                execute::Fault::Control(execute::Cause::WorkerFailed { cpu }) if *cpu == failed
            )));
            assert!(faults.iter().any(|fault| matches!(
                fault,
                execute::Fault::Worker(execute::Worker::Entry {
                    cpu,
                    source: Ok(bus::Event::Failed),
                    bus: bus::Report::Clean,
                    handoff: None,
                }) if *cpu == failed
            )));
        }
    }
}

fn cancel_gated_startup() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPU");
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
                        Watch::try_term().expect("pre-install termination");
                    }
                    let mut reported = Report(None);
                    let request = context.run(
                        topology::PROFILE_CONFIG,
                        (),
                        (),
                        &mut reported,
                        |_, _, core| {
                            let result = Session::run(core, Empty {}, |app| {
                                if matches!(mode, Cancellation::AfterInstall) {
                                    Watch::try_term().expect("installed termination");
                                }
                                drop(gate);
                                app.run(()).expect("worker shutdown")
                            });
                            result
                                .as_ref()
                                .map_err(|error| error.cause())
                                .expect("worker application");
                            result.ok().expect("validated application")
                        },
                        |result| result.expect("worker teardown"),
                    );
                    assert!(reported.0.is_none(), "native reclamation: {:?}", reported.0);
                    Ok::<_, Infallible>(request)
                },
                ClosedWatch,
            )
        };
        match mode {
            Cancellation::ObserverFailure => {
                let error = Tracker::fail_after(2, run)
                    .err()
                    .expect("observer allocation");
                let mut failures = 0;
                for failure in error.faults() {
                    assert!(matches!(
                        failure,
                        execute::Fault::Control(execute::Cause::Allocation(
                            alloc::Error::Exhausted
                        ))
                    ));
                    failures += 1;
                }
                assert_eq!(failures, 1);
            }
            _ => {
                let result = run();
                assert!(result.is_ok(), "startup cancellation {mode:?}: {result:?}");
            }
        }
    }
}
