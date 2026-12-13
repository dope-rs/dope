use std::{thread, time::Duration};

use dope_sys::{Timer as _, thread::Thread};
use dope_uring::Backend;
use o3::base::time::Positive;

pub(crate) fn run() {
    let _timer = <Backend as Thread>::Timer::try_new(Positive::from_millis::<150>())
        .expect("kernel watchdog creation");
    thread::sleep(Duration::from_secs(2));
}
