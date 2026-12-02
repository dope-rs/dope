use dope_core::driver::{life::creation::Attempt, route::KeyTag};
use dope_core::executor::session::Completion;
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};
pub mod common;

use std::{cell::Cell, ops::ControlFlow, rc::Rc, task::Poll, time};

use dope_core::driver::schedule::clock;
use dope_core::executor::{drain, drive};
use dope_runtime::shutdown;
use o3::base::time::Positive;

use crate::common::{
    runtime::executor::shutdown::{Count, DrainProbe, roots::*},
    scenario::{dispatch, rt::Configured},
};

#[test]
fn manual_observes_drop() {
    let mut finish = Completion::new();
    let stops = Rc::new(Cell::new(Some(0)));
    let ends = Rc::new(Cell::new(Some(0)));
    let root = Rc::new(Cell::new(false));
    let ordered = Rc::new(Cell::new(true));
    let mut reports = Events::default();

    {
        let generation = Configured::quic::<2, 8>().generation();
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        generation.run(
            &mut teardown,
            (),
            (),
            |_, _, sess| {
                let clock = sess.driver_ref().clock();
                let start = clock
                    .now()
                    .try_add(time::Duration::from_millis(1))
                    .expect("manual start deadline");
                assert!(
                    sess.with_at_for(
                        &mut finish,
                        dispatch::Builder::new(Count {
                            stops: Rc::clone(&stops),
                            ends: Rc::clone(&ends),
                            root: Some((Rc::clone(&root), Rc::clone(&ordered)))
                        })
                        .probe::<KeyTag<0>>(),
                        start,
                        TIMEOUT,
                        |mut app| {
                            let alive = app
                                .drive_at_for(start, TIMEOUT, ReadyDrop(Rc::clone(&root)))
                                .expect("manual fixed point");
                            assert!(clock::Deadline::from(clock.now()) == start);
                            assert!(alive, "root is alive when polled");
                        }
                    )
                    .is_ok()
                );
            },
            &mut reports,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("executor completion");
    };
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );

    assert!(root.get());
    assert!(
        ordered.get(),
        "progress and application shutdown follow root drop"
    );
    assert_eq!(stops.get(), Some(1));
    assert_eq!(ends.get(), Some(1));
}

#[test]
fn terminal_drops_root() {
    let mut finish = Completion::new();
    let mut create = Attempt::new();
    let stops = Rc::new(Cell::new(Some(0)));
    let ends = Rc::new(Cell::new(Some(0)));
    let drop = Rc::new(Cell::new(false));
    let valid = Rc::new(Cell::new(true));
    let pair = (shutdown::Pair::new()).expect("shutdown pair");
    let (source, trig) = pair.split();
    assert!(trig.fire().is_ok(), "fire shutdown");
    let mut reports = Events::default();

    let executor = Configured::quic::<2, 8>().try_source(&mut create, source);
    executor
        .as_ref()
        .map_err(|error| error.kind())
        .expect("executor creation");
    {
        let generation = executor.ok().expect("validated executor");
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        generation.run(
            &mut teardown,
            (),
            (),
            |_, _, sess| {
                assert!(
                    sess.with_quiesce(
                        &mut finish,
                        dispatch::Builder::new(Count {
                            stops: Rc::clone(&stops),
                            ends: Rc::clone(&ends),
                            root: None
                        })
                        .probe::<KeyTag<0>>(),
                        TIMEOUT,
                        |mut app| {
                            assert!(matches!(
                                app.drive(Dropped {
                                    dropped: Rc::clone(&drop),
                                    valid: Rc::clone(&valid),
                                }),
                                Err(drive::Error::Shutdown)
                            ));
                            assert!(drop.get(), "root drops before application shutdown");
                        }
                    )
                    .is_ok()
                );
            },
            &mut reports,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("executor completion");
    };
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );

    assert!(drop.get());
    assert!(valid.get(), "root is alive whenever polled");
    assert_eq!(stops.get(), Some(1));
    assert_eq!(ends.get(), Some(1));
}

#[test]
fn drain_orders_completion() {
    let fatal = Poll::Ready(Err(19));
    for (output, shutdown, left, draining) in [
        (Poll::Pending, true, 3, true),
        (Poll::Pending, true, usize::MAX, true),
        (fatal, false, 0, true),
        (Poll::Pending, true, 3, false),
        (fatal, false, 0, false),
        (fatal, true, 0, false),
    ] {
        let mut finish = Completion::new();
        let mut create = Attempt::new();
        let begun = Rc::new(Cell::new(false));
        let forced = Rc::new(Cell::new(false));
        let dropped = Cell::new(false);
        let polls = Cell::new(Some(0));
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        if shutdown {
            trigger.fire().expect("pre-install shutdown");
        }
        let config = if left == usize::MAX {
            Positive::from_millis::<1>()
        } else {
            Positive::from_millis::<50>()
        };
        let mut reports = Events::default();
        let executor = Configured::quic::<2, 8>().try_source(&mut create, source);
        executor
            .as_ref()
            .map_err(|error| error.kind())
            .expect("executor creation");
        {
            let generation = executor.ok().expect("validated executor");
            let mut teardown = dope_core::driver::life::domain::Teardown::default();
            generation.run(
                &mut teardown,
                (),
                (),
                |_, _, sess| {
                    let result = sess
                        .with_app(
                            &mut finish,
                            DrainProbe {
                                begun: Rc::clone(&begun),
                                forced: Rc::clone(&forced),
                                remaining: left,
                                deadline: None,
                                shutdown: None,
                            },
                            |app| {
                                let root = Outcome {
                                    output,
                                    polls: &polls,
                                    dropped: &dropped,
                                    begun: &begun,
                                };
                                if !draining {
                                    return match app.drive_until(root).expect("root or shutdown") {
                                        ControlFlow::Break(output) => output,
                                        ControlFlow::Continue(request) => {
                                            let _: dope_core::executor::Requested<
                                                shutdown::Source,
                                            > = request;
                                            Ok(())
                                        }
                                    };
                                }
                                match app.drive_drain(config, root).expect("root or shutdown") {
                                    ControlFlow::Break(output) => output,
                                    ControlFlow::Continue(report) => {
                                        let expected = if left == usize::MAX {
                                            drain::Outcome::Forced
                                        } else {
                                            drain::Outcome::Quiesced
                                        };
                                        assert!(report.outcome() == expected);
                                        Ok(())
                                    }
                                }
                            },
                        )
                        .expect("application cleanup");
                    assert_eq!(result, if output.is_pending() { Ok(()) } else { Err(19) });
                },
                &mut reports,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("executor completion");
        };
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
        assert!(dropped.get(), "root drops before drain begins");
        assert_eq!(polls.get(), Some(1));
        assert_eq!(begun.get(), draining && output.is_pending());
        assert_eq!(forced.get(), left == usize::MAX);
    }
}
