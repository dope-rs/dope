use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::{cell::Cell, rc::Rc, time, time::Duration};

use dope_manifold::timing::interval::Interval;
use dope_test::{
    fibers,
    harness::signals::{Gate, Progress as _},
    reclaim::Events,
};

use crate::common::{
    manifold::root::{Host, Root},
    scenario::Runtime,
};

#[test]
fn reuses_route_after_ticks() {
    let mut reports = Events(Vec::new());

    ().run(
        Runtime::throughput().config(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let armed = Interval::every_second(&mut session.driver()).expect("interval ready slot");
            let result = Session::run_for(
                session,
                Host::new(armed, Gate::new()),
                Duration::from_secs(2),
                |app| {
                    fibers::TEST
                        .try_pause(app, time::Duration::from_millis(20))
                        .expect("observation pause");
                },
            );
            assert!(result.is_ok(), "armed application teardown");

            let gate = Gate::new();
            let fired = Interval::every_second(&mut session.driver()).expect("interval ready slot");
            let result = Session::run_for(
                session,
                Host::new(fired, gate.clone()),
                Duration::from_secs(2),
                |app| {
                    assert_eq!(
                        fibers::TEST.try_wait(app, &gate, 1).expect("progress wait"),
                        fibers::Wait::Reached
                    )
                },
            );
            assert!(result.is_ok(), "ticked application teardown");

            let gate = Gate::new();
            let reused =
                Interval::every_second(&mut session.driver()).expect("interval ready slot");
            let result = Session::run_for(
                session,
                Host::new(reused, gate.clone()),
                Duration::from_secs(2),
                |app| {
                    fibers::TEST
                        .try_pause(app, time::Duration::from_millis(20))
                        .expect("observation pause");
                    assert_eq!(gate.hits(), 0, "stale tick crossed app scopes");
                    assert_eq!(
                        fibers::TEST.try_wait(app, &gate, 1).expect("progress wait"),
                        fibers::Wait::Reached
                    );
                },
            );
            assert!(result.is_ok(), "reused application teardown");
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}

#[test]
fn observes_manual_time() {
    let mut reports = Events(Vec::new());

    ().run(
        Runtime::throughput().config(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let start = session
                .driver()
                .driver_ref()
                .clock()
                .now()
                .try_add(time::Duration::from_millis(1))
                .expect("manual start must fit the clock");
            let observed = Rc::new(Cell::new(None));
            let interval =
                Interval::every_second(&mut session.driver()).expect("interval ready slot");
            let app = Host::recording(interval, Gate::new(), observed.clone());
            let result = Session::run_at(session, app, start, Duration::from_secs(2), |app| {
                let now = start
                    .try_add(time::Duration::from_secs(17))
                    .expect("manual turn must fit the clock");
                let polls = Cell::new(0);
                app.drive_on(now, Root(&polls))
                    .expect("manual coordinate turn");
                assert_eq!(polls.get(), 1, "root polled once");
                assert_eq!(observed.get(), Some(now.into_raw()));
            });
            assert!(result.is_ok(), "manual application teardown");
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}
