pub mod common;

use common::rt::thread::STACK;
use dope_core::{Backend, platform::thread::Join};
use dope_sys::thread::signal::{Acquire, Error, Source};

#[test]
fn rejects_worker() {
    let rejected = Join::scope(
        || {
            matches!(
                Source::<Backend>::scope(|_| Ok::<_, ()>(())),
                Err(Error::Acquire(Acquire::Thread))
            )
        },
        STACK,
        |worker| worker.finish(),
    )
    .expect("native worker");
    assert!(rejected);
}
