use dope_core::driver::route::KeyTag;
use dope_core::executor::{Build as _, session::Session};
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};
pub mod common;

use std::{cell::Cell, rc::Rc, time};

use dope_core::executor::{drive, session::Error};

use crate::common::{
    runtime::executor::shutdown::timeouts::*,
    scenario::{app::Empty, dispatch, rt::Configured},
};

#[test]
fn timeout_reuses_session() {
    let done = Rc::new(Cell::new(false));
    let gone = Rc::new(Cell::new(false));
    let out = Rc::new(Cell::new(false));
    let mut reports = Events::default();

    ().try_run(
        Configured::quic::<2, 8>().config(),
        (),
        (),
        &mut reports,
        |_, _, sess| {
            let clock = sess.driver().driver_ref().clock();
            let start = clock.now();
            {
                let error = Session::run_for(
                    sess,
                    dispatch::Builder::new(Stall {
                        done: Rc::clone(&done),
                        gone: Rc::clone(&gone),
                        out: Rc::clone(&out),
                    })
                    .probe::<KeyTag<0>>(),
                    time::Duration::ZERO,
                    |_| {
                        assert!(clock.now() >= start);
                        Err::<(), _>(Output(Rc::clone(&out)))
                    },
                )
                .err()
                .expect("stalled shutdown must report its deadline");
                assert!(!out.get());
                assert!(
                    matches!(
                        &error,
                        Error::Quiesce {
                            drive: drive::Error::QuiescenceTimeout,
                            disarm: None,
                            ..
                        }
                    ),
                    "unexpected stalled application failure: {:?}",
                    error.cause()
                );
                if let Error::Quiesce { output, .. } = error {
                    let output = output.err().expect("callback failure retained");
                    assert!(done.get() && gone.get());
                    assert!(!out.get());
                    assert!(Rc::ptr_eq(&output.0, &out));
                }
            }
            assert!(out.get());

            let reuse = clock.now();
            assert!(
                Session::run_for(sess, Empty {}, TIMEOUT, |_| {
                    assert!(clock.now() >= reuse);
                })
                .is_ok(),
                "forced finalization must leave the session reusable"
            );
        },
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("executor completion");
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}
