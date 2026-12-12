use dope_core::executor::session::PROPAGATE;
pub mod common;
use dope_test::fibers::Reach as _;

use std::{cell::Cell, rc::Rc, time, time::Duration};

use dope_manifold::timing::interval::Interval;
use dope_test::harness::Executor;
use dope_test::{
    fibers,
    harness::signals::{Gate, Progress as _},
};

use crate::common::{
    manifold::root::{Host, Root},
    scenario::Runtime,
};

#[test]
fn reuses_route_after_ticks() {
    Executor((), Runtime::throughput().config())
        .try_clean::<()>(|session, (), _| {
            let armed = Interval::every_second(session.driver()).expect("interval ready slot");
            let result = PROPAGATE.run(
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
            let fired = Interval::every_second(session.driver()).expect("interval ready slot");
            let result = PROPAGATE.run(
                session,
                Host::new(fired, gate.clone()),
                Duration::from_secs(3),
                |app| app.reach(&gate, 2),
            );
            assert!(result.is_ok(), "ticked application teardown");

            let gate = Gate::new();
            let reused = Interval::every_second(session.driver()).expect("interval ready slot");
            let result = PROPAGATE.run(
                session,
                Host::new(reused, gate.clone()),
                Duration::from_secs(2),
                |app| {
                    fibers::TEST
                        .try_pause(app, time::Duration::from_millis(20))
                        .expect("observation pause");
                    assert_eq!(gate.hits(), 0, "stale tick crossed app scopes");
                    app.reach(&gate, 1);
                },
            );
            assert!(result.is_ok(), "reused application teardown");
        })
        .expect("native lifecycle");
}

#[test]
fn observes_manual_time() {
    Executor((), Runtime::throughput().config())
        .try_clean::<()>(|session, (), _| {
            let start = session
                .driver()
                .driver_ref()
                .clock()
                .now()
                .try_add(time::Duration::from_millis(1))
                .expect("manual start must fit the clock");
            let observed = Rc::new(Cell::new(None));
            let interval = Interval::every_second(session.driver()).expect("interval ready slot");
            let app = Host::recording(interval, Gate::new(), observed.clone());
            let result = PROPAGATE.run(session, app, (start, Duration::from_secs(2)), |app| {
                let now = start
                    .try_add(time::Duration::from_secs(17))
                    .expect("manual turn must fit the clock");
                let polls = Cell::new(0);
                app.drive(now, Root(&polls))
                    .expect("manual coordinate turn");
                assert_eq!(polls.get(), 1, "root polled once");
                assert_eq!(observed.get(), Some(now.into_raw()));
            });
            assert!(result.is_ok(), "manual application teardown");
        })
        .expect("native lifecycle");
}
