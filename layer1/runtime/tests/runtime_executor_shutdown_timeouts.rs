use dope_core::executor::{Build as _, session::PROPAGATE};
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};
pub mod common;

use std::{cell::Cell, rc::Rc, time};

use dope_core::executor::{drive, session::Error};

use crate::common::{
    runtime::executor::shutdown::timeouts::*,
    scenario::{app::Empty, rt::QUIC},
};

#[test]
fn timeout_reuses_session() {
    let done = Rc::new(Cell::new(false));
    let gone = Rc::new(Cell::new(false));
    let out = Rc::new(Cell::new(false));
    let mut reports = Events::default();

    ().run(
        QUIC,
        (),
        (),
        &mut reports,
        |_, _, sess| {
            let clock = sess.driver().driver_ref().clock();
            let start = clock.now();
            {
                let error = PROPAGATE
                    .run_for(
                        sess,
                        Stall {
                            done: Rc::clone(&done),
                            gone: Rc::clone(&gone),
                            out: Rc::clone(&out),
                        },
                        time::Duration::ZERO,
                        |_| {
                            assert!(clock.now() >= start);
                            Err::<(), _>(Output(Rc::clone(&out)))
                        },
                    )
                    .err()
                    .expect("stalled shutdown must report its deadline");
                assert!(
                    matches!(
                        &error,
                        Error::Quiesce {
                            output: Err(output),
                            drive: drive::Error::QuiescenceTimeout,
                            disarm: None,
                        } if Rc::ptr_eq(&output.0, &out)
                    ),
                    "unexpected stalled application failure: {:?}",
                    error.cause()
                );
                assert!(done.get() && gone.get());
                assert!(!out.get());
            }
            assert!(out.get());

            let reuse = clock.now();
            assert!(
                PROPAGATE
                    .run_for(sess, Empty {}, TIMEOUT, |_| {
                        assert!(clock.now() >= reuse);
                    })
                    .is_ok(),
                "forced finalization must leave the session reusable"
            );
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();
}
