pub mod common;

use std::{cell::Cell, rc::Rc, time::Duration};

use dope_core::executor::{root::Runner as _, session::PROPAGATE};
use dope_manifold::timing::interval::Interval;
use dope_test::{
    harness::{
        Executor,
        signals::{Gate, Progress as _},
    },
    turn::{self, Reach as _},
};

use crate::common::{
    manifold::root::{Host, Root},
    scenario::Runtime,
};

#[test]
fn reuses_route_after_ticks() {
    Executor((), Runtime::throughput().config())
        .try_clean::<()>(|session, (), _| {
            for (ticks, seconds) in [(0, 2), (2, 3), (1, 2)] {
                let gate = Gate::new();
                let interval = Interval::every_second(session.driver()).expect("interval slot");
                let host = Host::new(interval, gate.clone());
                PROPAGATE
                    .run(session, host, Duration::from_secs(seconds), |app| {
                        if ticks < 2 {
                            turn::TEST
                                .try_pause(app, Duration::from_millis(20))
                                .expect("observation pause");
                            if ticks == 1 {
                                assert_eq!(gate.hits(), 0, "stale tick crossed app scopes");
                            }
                        }
                        if ticks != 0 {
                            app.reach(&gate, ticks);
                        }
                    })
                    .expect("interval teardown");
            }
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
                .try_add(Duration::from_millis(1))
                .expect("manual start must fit the clock");
            let observed = Rc::new(Cell::new(None));
            let interval = Interval::every_second(session.driver()).expect("interval ready slot");
            let app = Host::recording(interval, Gate::new(), observed.clone());
            PROPAGATE
                .run(session, app, (start, Duration::from_secs(2)), |app| {
                    let now = start
                        .try_add(Duration::from_secs(17))
                        .expect("manual turn must fit the clock");
                    let polls = Cell::new(0);
                    app.run_turns(now, Root(&polls))
                        .expect("manual coordinate turn");
                    assert_eq!(polls.get(), 1, "root polled once");
                    assert_eq!(observed.get(), Some(now.into_raw()));
                })
                .expect("manual application teardown");
        })
        .expect("native lifecycle");
}
