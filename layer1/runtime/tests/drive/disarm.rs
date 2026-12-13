use std::{cell::Cell, convert::Infallible, num::NonZero, pin};

use crate::common::scenario::{
    app::Empty,
    rt::{QUIC, Shutdown},
};
use dope_core::{
    Errno,
    driver::{route, schedule},
};
use dope_core::{
    executor::{
        self, InstallError, drive,
        session::{Error, Install, PROPAGATE},
    },
    topology::lending,
};
use dope_test::{
    harness::{Executor, scenario::TIMEOUT},
    reclaim::Reports,
};
use crate::common::runtime::{
    executor::disarm::{Child, Observer, Restore},
    topology::PROFILE_CONFIG,
};

#[test]
fn install_retains_disarm() {
    use o3::buffer::{
        resident,
        storage::provided::{self, Arenas as _},
    };
    use std::num::NonZeroU32;

    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    let mut bytes = *b"upload";
    let upload = bytes.as_mut_slice();
    let pointer = upload.as_mut_ptr();
    let mut arena = provided::raw::Arena::try_allocate(NonZeroU32::MIN)
        .expect("application slot")
        .initialize(());
    let returned = arena.scope(
        &mut resident::Domain::new(),
        |seed, provided::Roots(root), domain| {
            Executor((), PROFILE_CONFIG)
                .try_run(&mut reports, |session, _: &mut (), _| {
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
                    let app = Observer::<{ schedule::LIMIT + 1 }>::failing(&events, cause);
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
                })
                .expect("retirement")
        },
    );
    assert_eq!(returned.as_mut_ptr(), pointer);
    assert_eq!(returned, b"upload");
    reports.events().expect("valid reclaim observations");
}

#[test]
fn timeout_reuses_session() {
    let cause = Errno::try_from(libc::EPERM).expect("permission errno");
    Executor::audit::<route::Route, 0, ()>(PROFILE_CONFIG, [], |session, _, _| {
        Observer::<0, true>::timeout(session, Some(cause));
    });
    Executor((), QUIC)
        .try_clean(|session, _: &mut (), _| {
            Observer::<0, false>::timeout(session, None);
            let clock = session.driver_ref().clock();
            let start = clock.now();
            PROPAGATE
                .run(session, Empty {}, TIMEOUT, |_| {
                    assert!(clock.now() >= start)
                })
                .expect("reusable after forced finalization");
        })
        .expect("executor completion");
}

#[test]
fn lending_disarm_drop() {
    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    let events = Cell::new(0);
    let cause = Errno::try_from(libc::EPERM).expect("permission errno");
    Executor::try_stopped(PROFILE_CONFIG)
        .expect("shutdown")
        .try_run(&mut reports, |session, _: &mut (), _| {
            let owner = Observer::<0>::failing(&events, cause);
            let (result, ()) = PROPAGATE.lend(session, owner, |core, head| {
                let client = head.root_client();
                let state = pin::pin!(client);
                let complete = match Install::admit(core, head, ()) {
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

#[test]
fn resume_failure_output() {
    let count = NonZero::new(schedule::LIMIT + 1).expect("excess");
    for failure in [
        executor::raw::ParkError::Overflow,
        executor::raw::ParkError::Excess(count),
    ] {
        Executor((), PROFILE_CONFIG)
            .try_clean(|core, _: &mut (), _| {
                let events = Cell::new(0);
                let cause = Errno::try_from(libc::EPERM).expect("permission errno");
                let parent = Restore {
                    owner: Observer::failing(
                        &events,
                        Errno::try_from(libc::EIO).expect("io errno"),
                    ),
                    failure,
                };
                let (result, ()) = PROPAGATE.lend(core, parent, |core, head| {
                    let child = Observer::<0>::failing(&events, cause);
                    let done = match Install::admit(core, head, ()) {
                        Ok(session) => session.with_app::<_, Infallible, _, _>(child, |_| 37u8),
                        Err(done) => done,
                    };
                    (done, ())
                });
                assert!(
                    matches!(&result, Err(lending::Error::Run(Error::Quiesce {
                        output: 37,
                        drive: drive::Error::ResumePlan(plan),
                        disarm: Some(first),
                    })) if *plan == failure && *first == cause),
                    "{result:?}"
                );
                assert_eq!(events.get() & 0xfffff, 0x34734);
            })
            .expect("resume failure cleanup");
    }
}
