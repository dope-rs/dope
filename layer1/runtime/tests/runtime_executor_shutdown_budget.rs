use dope_core::executor::session::PROPAGATE;
use dope_test::harness::Executor;
pub mod common;

use std::{thread, time};

use crate::common::{runtime::executor::shutdown::budget::*, scenario::rt::QUIC};

#[test]
fn starts_after_call() {
    for manual in [false, true] {
        Executor((), QUIC)
            .try_clean(|sess, _: &mut (), _| {
                let timeout = time::Duration::from_millis(50);
                let app = Quiesce::default();
                let result = if manual {
                    let start = sess
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(time::Duration::from_millis(1))
                        .expect("manual start deadline");
                    PROPAGATE.run(sess, app, (start, timeout), |_| elapse(timeout))
                } else {
                    PROPAGATE.run(sess, app, timeout, |_| elapse(timeout))
                };
                assert!(
                    result.is_ok(),
                    "callback time must not consume the quiescence budget; manual={manual}"
                );
            })
            .expect("executor completion");
    }
}

fn elapse(timeout: time::Duration) {
    let start = time::Instant::now();
    while start.elapsed() <= timeout {
        thread::yield_now();
    }
}
