use dope_core::executor::{self, Build as _};
pub mod common;
use std::{cell, convert::Infallible, iter, mem, rc::Rc, time};

use dope_core::{
    driver::life::{creation::Attempt, domain},
    io::fd::try_limit,
    platform::affinity::Cpu,
};
use dope_runtime::{
    process::{self, lifecycle},
};
use dope_test::alloc::Tracker;
use o3::{alloc, depot::capacity};
use process::failure::{config, create, execute};

use crate::common::{fork::{Owner, Rejected}, process::{Cpus as _, Input, Resources}};
use o3::mem::slot;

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
    common::process::cancel_gated_startup();
    common::process::repeated_install();
    common::process::workers_shutdown();
    common::process::terminal_failure();
}

fn rejects_partial_workers() {
    let [first, second] = <[Cpu; 2]>::try_current().expect("required available CPUs");
    let process = process::Process::pinned([first, second]).expect("two distinct CPUs");
    let mapped = cell::Cell::new(0);
    let mut signal = mem::MaybeUninit::uninit();
    let result = process.run(
        slot::Vacant::new(&mut signal),
        [()].into_iter().map(|()| mapped.set(mapped.get() + 1)),
        |(), _| Err(()),
    );
    assert!(matches!(
        result.err().and_then(|error| error.faults().next()),
        Some(execute::Fault::Control(execute::Cause::Config(config::Error::ResourceCount {
            actual: 1,
            required: 2,
        })))
    ));
    assert_eq!(mapped.get(), 0);
}
fn rejects_duplicate_cpus() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPUs");
    let result = process::Process::pinned([cpu, cpu]);
    assert!(matches!(
        result,
        Err(create::Error::Config(config::Error::DuplicateCpu(actual))) if actual == cpu
    ));
}

fn accepts_unbounded_hint() {
    let [first, second] = <[Cpu; 2]>::try_current().expect("required available CPUs");
    let mut cpus = [first, second].into_iter();
    let cpus = iter::from_fn(move || cpus.next());
    assert!(process::Process::pinned(cpus).is_ok());
}

fn rejects_huge_reservation() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPUs");
    let result = process::Process::pinned(iter::repeat(cpu));
    assert!(matches!(
        result,
        Err(create::Error::Allocation(alloc::Error::Overflow))
    ));
}

fn reports_alloc_failure() {
    let cpus = <[Cpu; 2]>::try_current().expect("required available CPUs");
    let result = Tracker::fail_after(0, || process::Process::pinned(cpus));
    assert!(matches!(
        result,
        Err(create::Error::Allocation(alloc::Error::Exhausted))
    ));
    let process = process::Process::pinned(cpus).expect("two CPU topology fits");
    let mapped = cell::Cell::new(0);
    let mut signal = mem::MaybeUninit::uninit();
    let result = Tracker::fail_after(0, || {
        process.run(
            slot::Vacant::new(&mut signal),
            [1_u64, 2].into_iter().map(|input| {
                mapped.set(mapped.get() + 1);
                input
            }),
            |_, _| Err(()),
        )
    });
    assert!(matches!(
        result.err().and_then(|error| error.faults().next()),
        Some(execute::Fault::Control(execute::Cause::Allocation(alloc::Error::Exhausted)))
    ));
    assert_eq!(mapped.get(), 0);
}
fn reports_startup_failure() {
    for allocation in [true, false] {
        let (main, worker) = lifecycle::Main::try_pair().expect("lifecycle pair");
        let outcome = worker.run(|source| {
            let mut attempt = Attempt::new();
            if allocation {
                let result = Tracker::fail_after(0, || {
                    source.try_build(&mut attempt, common::runtime::topology::PROFILE_CONFIG)
                });
                assert!(matches!(
                    result,
                    Err(executor::create::Error::Driver(
                        dope_core::driver::result::CreateError::Allocation(alloc::Error::Exhausted)
                    ))
                ));
            } else {
                let executor = source
                    .try_build(&mut attempt, common::runtime::topology::PROFILE_CONFIG)
                    .map_err(|error| format!("{:?}", error.kind()))
                    .expect("executor");
                let borrowed = cell::Cell::new(7);
                let plan = common::runtime::executor::storage::Collision {
                    capacity: capacity::Count::new(1),
                    borrowed: &borrowed,
                    local: Rc::new(()),
                };
                {
                    let generation = executor;
                    let mut teardown = dope_core::driver::life::domain::Teardown::default();
                    let result = dope_core::executor::try_enter(
                        generation,
                        &mut teardown,
                        plan,
                        dope_test::scope::Run::new(|_, _| ()),
                        drop,
                    );
                    assert!(matches!(result, Err(domain::Error::Storage(_))));
                };
            }
            assert!(matches!(
                main.wait_ready(time::Duration::ZERO),
                Err(lifecycle::WaitError::Event(
                    process::failure::bus::Event::Failed
                ))
            ));
            Ok::<_, Infallible>(())
        });
        assert!(matches!(
            outcome,
            lifecycle::Outcome::Failed {
                output: Ok(()),
                report: process::failure::bus::Report::Clean,
            }
        ));
    }
}

fn preserves_nofile_limit() {
    let [cpu] = <[Cpu; 1]>::try_current().expect("required available CPU");
    let before = try_limit().expect("query open-file limit");
    assert!(
        process::Process::pinned([cpu]).is_ok()
    );
    assert_eq!(try_limit().expect("query open-file limit"), before);
}

fn rejects_invalid_iterator() {
    let cpus = <[Cpu; 2]>::try_current().expect("required available CPUs");
    for actual in [0, 1, 3, usize::MAX] {
        let mut dropped = [Some(0); 3];
        let mapped = cell::Cell::new(0);
        let process = process::Process::pinned(cpus).expect("two CPUs");
        let mut signal = mem::MaybeUninit::uninit();
        let result = process.run(
            slot::Vacant::new(&mut signal),
            Resources { values: 0..actual, declared: 2 }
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
    let process = process::Process::pinned(cpus).expect("one CPU");
    let mut dropped = Some(0);
    let copies = cell::Cell::new(0);
    let mut signal = mem::MaybeUninit::uninit();
    let result = process.fork_gated(
        slot::Vacant::new(&mut signal),
        Owner { drops: &mut dropped, value: 41 },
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
        common::process::ClosedWatch,
    );
    assert_eq!(copies.get(), 0);
    assert_eq!(dropped, Some(1));
    assert_eq!(result.err().into_iter().flat_map(execute::Error::faults).filter(|fault|
        matches!(fault, execute::Fault::Worker(execute::Worker::Entry {
            source: Rejected(0), ..
        }))
    ).count(), 1);
}

fn orders_replicas() {
    let cpus = <[Cpu; 3]>::try_current().expect("required available CPUs");
    let process = process::Process::pinned(cpus).expect("three CPUs");
    let mut original = Some(0);
    let mut replicas = [Some(0); 3];
    let copies = cell::Cell::new(0);
    let mut signal = mem::MaybeUninit::uninit();
    let result = process.fork_gated(
        slot::Vacant::new(&mut signal),
        Owner { drops: &mut original, value: 41 },
        replicas.iter_mut().zip([1, 2, 3]),
        |owner, (drops, value)| {
            copies.set(copies.get() + 1);
            assert_eq!(value, copies.get());
            Ok::<_, Rejected>(Owner { drops, value: owner.value + value })
        },
        |mut owner, (_, value)| {
            assert_eq!(copies.get(), 2);
            assert_eq!(value, 3);
            owner.value += value;
            owner
        },
        |_, _, _| Err(Rejected(0)),
        common::process::ClosedWatch,
    );
    assert_eq!(original, Some(1));
    assert_eq!(replicas, [Some(1), Some(1), Some(0)]);
    assert_eq!(result.err().into_iter().flat_map(execute::Error::faults).filter(|fault|
        matches!(fault, execute::Fault::Worker(execute::Worker::Entry {
            source: Rejected(0), ..
        }))
    ).count(), 3);
}

fn retains_replica_failure() {
    let cpus = <[Cpu; 3]>::try_current().expect("required available CPUs");
    let process = process::Process::pinned(cpus).expect("three CPUs");
    let mut original = Some(0);
    let mut replicas = [Some(0); 3];
    let finished = cell::Cell::new(0);
    let mut signal = mem::MaybeUninit::uninit();
    let result = process.fork_gated(
        slot::Vacant::new(&mut signal),
        Owner { drops: &mut original, value: 41 },
        replicas.iter_mut().zip([1, 2, 3]),
        |owner, (drops, value)| {
            if value == 2 {
                return Err(Rejected(owner.value + value));
            }
            Ok(Owner { drops, value: owner.value + value })
        },
        |owner, _| {
            finished.set(finished.get() + 1);
            owner
        },
        |_, _, _| Err(Rejected(0)),
        common::process::ClosedWatch,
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
