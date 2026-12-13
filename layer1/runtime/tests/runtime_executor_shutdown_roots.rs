use dope_core::executor::root::Runner as _;
use dope_core::executor::{Requested, session::PROPAGATE};
use dope_test::harness::{Executor, scenario::TIMEOUT};
pub mod common;

use std::{cell::Cell, ops::ControlFlow, task::Poll, time};

use dope_core::driver::schedule::clock;
use dope_core::executor::{drain, drive};
use dope_runtime::shutdown;
use o3::base::time::Positive;

use crate::common::{
    runtime::executor::shutdown::{Count, DrainProbe, roots::*},
    scenario::rt::{QUIC, Shutdown},
};

#[test]
fn manual_observes_drop() {
    let root = Cell::new(false);
    let count = Count {
        root: Some(&root),
        ..Count::default()
    };
    Executor((), QUIC)
        .try_clean(|sess, _: &mut (), _| {
            let clock = sess.driver_ref().clock();
            let start = clock
                .now()
                .try_add(time::Duration::from_millis(1))
                .expect("manual start deadline");
            PROPAGATE
                .run(sess, &count, (start, TIMEOUT), |app| {
                    let ready = Dropped(&root, Poll::Ready(true));
                    assert!(
                        app.run_turns((start, TIMEOUT), ready)
                            .expect("manual fixed point")
                    );
                    assert!(clock::Deadline::from(clock.now()) == start);
                })
                .expect("manual shutdown");
        })
        .expect("executor completion");
    assert!(root.get());
    count.assert_once();
}

#[test]
fn terminal_drops_root() {
    let root = Cell::new(false);
    let count = Count::default();
    Executor::try_stopped(QUIC)
        .expect("shutdown")
        .try_clean(|sess, _: &mut (), _| {
            PROPAGATE
                .run(sess, &count, TIMEOUT, |app| {
                    assert!(matches!(
                        app.run_turns((), Dropped(&root, Poll::Pending)),
                        Err(drive::Error::Shutdown)
                    ));
                    assert!(root.get(), "root drops before application shutdown");
                })
                .expect("terminal shutdown");
        })
        .expect("executor completion");
    count.assert_once();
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
        let begun = Cell::new(false);
        let forced = Cell::new(false);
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
        Executor(source, QUIC)
            .try_clean(|sess, _: &mut (), _| {
                let result = PROPAGATE
                    .run(
                        sess,
                        DrainProbe {
                            begun: &begun,
                            forced: &forced,
                            remaining: Cell::new(left),
                            deadline: None,
                            shutdown: Cell::new(None),
                        },
                        (),
                        |app| {
                            let root = Outcome {
                                output,
                                polls: &polls,
                                dropped: &dropped,
                                begun: &begun,
                            };
                            if !draining {
                                return match app.drive_until((), root).expect("root or shutdown") {
                                    ControlFlow::Break(output) => output,
                                    ControlFlow::Continue(request) => {
                                        let _: Requested<shutdown::Source> = request;
                                        Ok(())
                                    }
                                };
                            }
                            match app.drive_drain((), config, root).expect("root or shutdown") {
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
            })
            .expect("executor completion");
        assert!(dropped.get(), "root drops before drain begins");
        assert_eq!(polls.get(), Some(1));
        assert_eq!(begun.get(), draining && output.is_pending());
        assert_eq!(forced.get(), left == usize::MAX);
    }
}
