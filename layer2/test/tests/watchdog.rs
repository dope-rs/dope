pub mod common;

use std::{convert::Infallible, thread::sleep, time};

use dope_test::harness::{scenario::process::watchdog::Watchdog, server::Pair};

use common::harness::{E2E_DEADLINE, STARTUP_TIMEOUT};

fn main() {
    if Watchdog::try_child("watchdog_kills_hang").expect("watchdog child") {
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
}
