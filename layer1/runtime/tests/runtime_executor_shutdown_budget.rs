use dope_core::driver::route::KeyTag;
use dope_core::executor::{Build as _, session::Session};
use dope_test::reclaim::Events;
pub mod common;

use std::{thread, time};

use crate::common::{
    runtime::executor::shutdown::budget::*,
    scenario::{dispatch, rt::Configured},
};

#[test]
fn starts_after_call() {
    for manual in [false, true] {
        let mut reports = Events::default();
        ().try_run(
            Configured::quic::<2, 8>().config(),
            (),
            (),
            &mut reports,
            |_, _, sess| {
                let timeout = time::Duration::from_millis(50);
                let app = dispatch::Builder::new(Quiesce::default()).probe::<KeyTag<0>>();
                let result = if manual {
                    let start = sess
                        .driver()
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(time::Duration::from_millis(1))
                        .expect("manual start deadline");
                    Session::run_at(sess, app, start, timeout, |_| elapse(timeout))
                } else {
                    Session::run_for(sess, app, timeout, |_| elapse(timeout))
                };
                assert!(
                    result.is_ok(),
                    "callback time must not consume the quiescence budget; manual={manual}"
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
}

fn elapse(timeout: time::Duration) {
    let start = time::Instant::now();
    while start.elapsed() <= timeout {
        thread::yield_now();
    }
}
