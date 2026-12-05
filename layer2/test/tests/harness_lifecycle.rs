use std::{
    cell::Cell, convert::Infallible, env, os::unix::process::ExitStatusExt as _, thread::sleep,
    time,
};

use dope_core::{executor::session::Session, platform::thread};
use dope_runtime::process::{STACK, control};
use dope_test::harness::Executor;
use dope_test::{
    harness::{
        scenario::{
            TIMEOUT,
            process::{CHILD, Test},
            run,
        },
        server::Pair,
    },
    reclaim::Events,
};

pub mod common;
use common::harness::{CONFIG, E2E_DEADLINE, LateFailure, STARTUP_TIMEOUT};

#[test]
fn reports_creation_error() {
    use dope_core::driver::{
        life::creation::Cause,
        result::CreateKind,
        settings::{Schedule, demands::slots::Slots, errors::Config},
    };
    use dope_core::executor::Kind;

    let config = CONFIG.set_schedule(Schedule::new(Slots::MAX, Slots::ZERO));
    let called = Cell::new(false);
    let mut reports = Events::default();
    Executor((), config).run(
        &mut reports,
        |_| called.set(true),
        |native| {
            assert!(matches!(
                native,
                Err(Cause::Create(Kind::Driver(CreateKind::Plan(
                    Config::ReadyCapacity {
                        files: 16,
                        ready: u32::MAX,
                        maximum: u32::MAX,
                    }
                ))))
            ))
        },
    );
    assert!(!called.get());
}

#[test]
fn startup_timeout_wins() {
    for failed in [false, true] {
        let harness = Pair::bind()
            .and_then(|pair| pair.timeouts(STARTUP_TIMEOUT, E2E_DEADLINE))
            .expect("bounded harness");
        let started = Cell::new(false);
        let error = harness.run_unbound(
            |source| {
                source
                    .control()
                    .wait_until(time::Instant::now() + E2E_DEADLINE)
                    .expect("startup timeout requests shutdown");
                if failed {
                    return Err(LateFailure);
                }
                let mut reports = Events::default();
                Executor(source, CONFIG).run(
                    &mut reports,
                    |core| {
                        Session::run_for(core, (), TIMEOUT, |app| {
                            let _request = app.run(()).expect("application shutdown");
                        })
                        .expect("application teardown");
                    },
                    |native| native.expect("server executor"),
                );
                assert!(
                    reports.0.is_empty(),
                    "unexpected reclamation: {:?}",
                    reports.0
                );
                Ok(())
            },
            |_| started.set(true),
        );
        let (timeout, elapsed) = match error {
            Err(run::Error::Readiness(control::WaitError::Timeout { timeout, elapsed })) => {
                Some((timeout, elapsed))
            }
            _ => None,
        }
        .expect("readiness deadline takes precedence over late installation and failure");
        assert_eq!(timeout, STARTUP_TIMEOUT);
        assert!(elapsed >= timeout);
        assert!(!started.get(), "late startup must not invoke the client");
    }
}

#[test]
fn watchdogs_are_isolated() {
    let mut group = thread::Builder::try_new(8).expect("parallel watchdog owners");
    for _ in 0..8 {
        group
            .try_push(
                || {
                    Pair::bind().expect("parallel harness").run_unbound(
                        |source| {
                            let mut reports = Events::default();
                            Executor(source, CONFIG).run(
                                &mut reports,
                                |core| {
                                    Session::run_for(core, (), TIMEOUT, |app| {
                                        let _request = app.run(()).expect("application shutdown");
                                    })
                                    .expect("application teardown");
                                },
                                |native| native.expect("server executor"),
                            );
                            assert!(
                                reports.0.is_empty(),
                                "unexpected reclamation: {:?}",
                                reports.0
                            );
                            Ok::<_, Infallible>(())
                        },
                        |addr| addr.ip().is_loopback(),
                    )
                },
                (),
            )
            .expect("parallel watchdog input");
    }
    group.scope(|mut workers| {
        workers.start(STACK).expect("parallel watchdog start");
        for ((), result) in workers.finish() {
            assert!(matches!(result, Ok(true)), "independent watchdog");
        }
    });
}

#[test]
fn watchdog_kills_hang() {
    let command = Test {
        name: "watchdog_kills_hang",
    }
    .signal(
        &env::current_exe().expect("current test executable"),
        env::var_os(CHILD).as_deref(),
    );
    if let Some(mut command) = command {
        let output = command.output().expect("spawn watchdog child test");
        assert_eq!(output.status.signal(), Some(libc::SIGKILL), "{output:?}");
    } else {
        Pair::bind()
            .and_then(|pair| pair.timeouts(STARTUP_TIMEOUT, time::Duration::from_millis(100)))
            .expect("bounded harness")
            .run_unbound(
                |_source| {
                    sleep(E2E_DEADLINE);
                    Ok::<_, Infallible>(())
                },
                |addr| addr,
            )
            .expect("stalled server returned before the watchdog killed it");
    }
}
