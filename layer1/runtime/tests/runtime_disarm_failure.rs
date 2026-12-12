use std::{cell::Cell, convert::Infallible, pin, ptr, time::Duration};

use dope_core::{
    Errno,
    driver::{route, schedule},
};
use dope_core::{
    executor::{
        InstallError, drive,
        session::{Error, PROPAGATE, Session},
    },
    topology::lending,
};
use dope_runtime::shutdown;
use dope_test::{harness::Executor, reclaim::Reports};

pub mod common;

use crate::common::runtime::{
    executor::disarm::{Child, Observer, Output},
    topology::PROFILE_CONFIG,
};

#[test]
fn install_retains_disarm() {
    use dope_core::driver::{life::domain, storage::Roots};
    use o3::buffer::{resident, storage::provided};
    use std::num::NonZeroU32;

    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    let mut place = domain::Place::default();
    let mut bytes = *b"upload";
    let upload = bytes.as_mut_slice();
    let pointer = upload.as_mut_ptr();
    let mut arena = provided::raw::Arena::try_allocate(NonZeroU32::MIN)
        .expect("application slot")
        .initialize(());
    let returned = domain::Generation::try_new(PROFILE_CONFIG, &mut place)
        .unwrap_or_else(|error| panic!("driver: {:?}", error.kind()))
        .scope(
            &mut arena,
            upload,
            |upload, Roots(root), session, domain: &mut resident::Domain, seed| {
                let budget = domain.try_budget(6, seed).expect("budget");
                let loan = root
                    .vacant()
                    .expect("vacant")
                    .try_insert(upload, 6)
                    .map_err(|error| error.discard())
                    .expect("borrowed upload");
                let held = loan
                    .into_shared()
                    .bill::<provided::raw::Paid<_>>()
                    .try_account(budget)
                    .expect("upload charge");
                let events = Cell::new(0);
                let cause = Errno::try_from(libc::EPERM).expect("permission errno");
                let mut called = false;
                let app = Observer::<{ schedule::LIMIT + 1 }> {
                    events: &events,
                    stalled: false,
                    cause,
                };
                let result = PROPAGATE.run(session, app, (), |_| {
                    called = true;
                    drop(held);
                });
                assert!(
                    matches!(&result, Err(Error::Install {
                            cause: InstallError::Coordinators { count, limit },
                            disarm: Some(error),
                        }) if count.get() == schedule::LIMIT + 1
                            && *limit == schedule::LIMIT && *error == cause),
                    "{result:?}"
                );
                assert!(!called);
                assert_eq!(events.get(), 0x1234);
                let returned = root.pop_returned().expect("unsubmitted upload");
                assert_eq!(budget.resident(), 0);
                returned
            },
            &mut reports,
        )
        .unwrap_or_else(|error| panic!("retirement: {:?}", error.cause()));
    assert_eq!(returned.as_mut_ptr(), pointer);
    assert_eq!(returned, b"upload");
    reports.events().expect("valid reclaim observations");
}

#[test]
fn quiesce_disarm_output() {
    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    Executor((), PROFILE_CONFIG)
        .try_run(&mut reports, |session, _: &mut (), _| {
            let events = Cell::new(0);
            let out = Cell::new(false);
            let cause = Errno::try_from(libc::EPERM).expect("permission errno");
            let app = Observer::<0> {
                events: &events,
                stalled: true,
                cause,
            };
            {
                let error = PROPAGATE
                    .run(session, app, Duration::ZERO, |_| Err::<(), _>(Output(&out)))
                    .err()
                    .expect("retained output and cleanup failures");
                assert!(
                    matches!(&error, Error::Quiesce {
                                output: Err(output),
                                drive: drive::Error::QuiescenceTimeout,
                                disarm: Some(error),
                            } if *error == cause && ptr::eq(output.0, &out)),
                    "{:?}",
                    error.cause()
                );
                assert_eq!(events.get(), 0x1234);
                assert!(!out.get(), "callback output remains owned by its caller");
            }
            assert!(out.get());
        })
        .expect("executor completion");
    reports.events().expect("valid reclaim observations");
}

#[test]
fn lending_disarm_drop() {
    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    let events = Cell::new(0);
    let cause = Errno::try_from(libc::EPERM).expect("permission errno");
    let (source, trigger) = shutdown::Pair::new().expect("shutdown source").split();
    trigger.fire().expect("request shutdown");
    Executor(source, PROFILE_CONFIG)
        .try_run(&mut reports, |session, _: &mut (), _| {
            let owner = Observer::<0> {
                events: &events,
                stalled: false,
                cause,
            };
            let (result, ()) = PROPAGATE.lend(session, owner, |core, head| {
                let client = head.root_client();
                let state = pin::pin!(client);
                let complete = match Session::admit(core, head, ()) {
                    Ok(session) => session.with_app::<_, Infallible, _, _>(
                        Child {
                            client: state.as_ref(),
                        },
                        |app| app.run(()),
                    ),
                    Err(complete) => complete,
                };
                (complete, ())
            });
            let error = match result.err().expect("reported cleanup failure") {
                lending::Error::Build(error) => match error {},
                lending::Error::Run(error) => error,
            };
            assert!(
                matches!(&error, Error::Quiesce {
                    output: Ok(_),
                    drive: drive::Error::TimerDisarm(error),
                    disarm: None,
                } if *error == cause),
                "{:?}",
                error.cause()
            );
            assert_eq!(events.get(), 0x162534, "client precedes provider cleanup");
        })
        .expect("lifecycle domain");
    reports.events().expect("valid reclaim observations");
}
