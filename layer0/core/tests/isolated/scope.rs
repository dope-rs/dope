use dope_core::Backend;
use dope_sys::thread::Join;
use dope_sys::thread::signal::{Acquire, Error, Source};
use dope_test::harness::scenario::process::Entry;

use crate::common::rt::thread::STACK;

pub(crate) struct Policy;

impl Entry for Policy {
    extern "C" fn run() {
        assert!(matches!(
            Source::<Backend>::scope(|_| {
                assert!(matches!(
                    Source::<Backend>::scope(|_| Ok::<_, ()>(())),
                    Err(Error::Acquire(Acquire::Busy))
                ));
                Err::<(), _>(7)
            }),
            Err(Error::Run(7))
        ));
        Source::<Backend>::scope(|_| Ok::<_, ()>(())).expect("released signal scope");
    }
}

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
