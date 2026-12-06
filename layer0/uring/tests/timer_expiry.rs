use std::{thread, time::Duration};

use dope_sys::{Timer as _, thread::Thread};
use dope_test::harness::scenario::process::watchdog::Watchdog;
use dope_uring::Backend;
use o3::base::time::Positive;

fn main() {
    if Watchdog::try_child("expiry_kills_owner").expect("watchdog child") {
        let _timer = <Backend as Thread>::Timer::try_new(Positive::from_millis::<150>())
            .expect("kernel watchdog creation");
        thread::sleep(Duration::from_secs(2));
    }
}
