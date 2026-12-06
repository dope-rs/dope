use dope_core::executor::{Build as _, session::PROPAGATE};
use dope_test::reclaim::Events;
pub mod common;

use std::{thread, time};

use crate::common::{runtime::executor::shutdown::budget::*, scenario::rt::QUIC};

#[test]
fn starts_after_call() {
    for manual in [false, true] {
        let mut reports = Events::default();
        ().run(
            QUIC,
            (),
            (),
            &mut reports,
            |_, _, sess| {
                let timeout = time::Duration::from_millis(50);
                let app = Quiesce::default();
                let result = if manual {
                    let start = sess
                        .driver()
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(time::Duration::from_millis(1))
                        .expect("manual start deadline");
                    PROPAGATE.run_at(sess, app, start, timeout, |_| elapse(timeout))
                } else {
                    PROPAGATE.run_for(sess, app, timeout, |_| elapse(timeout))
                };
                assert!(
                    result.is_ok(),
                    "callback time must not consume the quiescence budget; manual={manual}"
                );
            },
            |result| result.expect("executor completion"),
        );
        reports.assert_empty();
    }
}

fn elapse(timeout: time::Duration) {
    let start = time::Instant::now();
    while start.elapsed() <= timeout {
        thread::yield_now();
    }
}
