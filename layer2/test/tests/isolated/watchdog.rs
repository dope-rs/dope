use std::{convert::Infallible, thread::sleep, time};

use dope_test::harness::server::Pair;

use crate::common::harness::{E2E_DEADLINE, STARTUP_TIMEOUT};

pub(crate) fn run() {
    Pair::bind()
        .and_then(|pair| pair.timeouts(STARTUP_TIMEOUT, time::Duration::from_millis(100)))
        .expect("bounded harness")
        .run_unbound(
            |_source| {
                sleep(E2E_DEADLINE);
                Ok::<_, Infallible>(())
            },
            |addr| addr,
        )
        .expect("stalled server");
}
