use dope_core::executor::session::PROPAGATE;
use dope_test::harness::{Executor, scenario::TIMEOUT};
pub mod common;

use std::{cell::Cell, rc::Rc, time};

use dope_core::executor::{drive, session::Error};

use crate::common::{
    runtime::executor::shutdown::timeouts::*,
    scenario::{app::Empty, rt::QUIC},
};

#[test]
fn timeout_reuses_session() {
    let done = Cell::new(false);
    let gone = Cell::new(false);
    let out = Rc::new(Cell::new(false));

    Executor((), QUIC)
        .try_clean(|sess, _: &mut (), _| {
            let clock = sess.driver_ref().clock();
            let start = clock.now();
            {
                let error = PROPAGATE
                    .run(
                        sess,
                        Stall {
                            done: &done,
                            gone: &gone,
                            out: &out,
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
                    .run(sess, Empty {}, TIMEOUT, |_| {
                        assert!(clock.now() >= reuse);
                    })
                    .is_ok(),
                "forced finalization must leave the session reusable"
            );
        })
        .expect("executor completion");
}
