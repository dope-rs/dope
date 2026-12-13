use std::convert::Infallible;

use dope_core::Backend;
use dope_sys::thread::signal::Source;
use dope_test::harness::{Interrupt, scenario::Signal};

fn main() {
    let before = Interrupt::try_capture().expect("original signal policy");
    Source::<Backend>::scope(|source| {
        Signal::Interrupt.try_send().expect("interrupt");
        source.wait().expect("interrupt received");
        Ok::<_, Infallible>(())
    })
    .expect("interrupt cleanup");

    let after = Interrupt::try_capture().expect("restored signal policy");
    assert_eq!(after, before);
}
