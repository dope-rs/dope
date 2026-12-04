use std::{cell::Cell, convert::Infallible, time::Instant};

use dope_core::driver::{
    life::{creation::Attempt, domain},
    storage,
};
use dope_core::executor::{self, Build as _, session::Completion};
use dope_test::{harness::scenario::TIMEOUT, scope::Run};

pub mod common;

use crate::common::{
    runtime::topology::{PROFILE_CONFIG, YieldOnce},
    scenario::app::Empty,
};

#[test]
fn installs_earlier_clock() {
    let mut attempt = Attempt::new();
    let driver =
        ().try_build(&mut attempt, PROFILE_CONFIG)
            .map_err(|error| format!("{:?}", error.kind()))
            .expect("driver");
    let mut teardown = domain::Teardown::default();
    executor::enter(
        driver,
        &mut teardown,
        (),
        Run::new(|_, session| {
            let before = Instant::now();
            let mut start = session.admit(None).ok().expect("start");
            let clock = start.driver().driver_ref().clock();
            let building = Instant::now();
            let bound = start
                .with_app::<_, Infallible, _>(Empty {}, |_| clock.now().into_raw())
                .finish(&mut Completion::new())
                .expect("owned application");
            assert!((before..=building).contains(&bound));
        }),
        drop,
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("domain");
}

#[test]
fn yields_before_publish() {
    let mut finish = Completion::new();
    let storage = (
        storage::Value::new(Cell::new(0)),
        storage::Value::new(Cell::new(0)),
    );
    let mut attempt = Attempt::new();
    let driver =
        ().try_build(&mut attempt, PROFILE_CONFIG)
            .map_err(|error| format!("{:?}", error.kind()))
            .expect("driver");
    let mut teardown = domain::Teardown::default();
    let mut reports = Vec::new();
    executor::enter(
        driver,
        &mut teardown,
        storage,
        Run::new(|storage, mut session| {
            let (left, right) = storage.pinned().get_ref();
            session
                .drive(YieldOnce(left))
                .expect("first boot")
                .expect("first");
            assert_eq!((left.get(), right.get()), (2, 0));
            session
                .drive(YieldOnce(right))
                .expect("second boot")
                .expect("second");
            session
                .with_quiesce(&mut finish, Empty {}, TIMEOUT, |_| {})
                .expect("finalize");
            assert_eq!((left.get(), right.get()), (2, 2));
        }),
        |event| reports.push(event),
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("yielding domain");
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
