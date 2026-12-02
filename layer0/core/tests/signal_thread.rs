use dope_core::platform::signal::{Acquire, Error, Source};

#[test]
fn rejects_worker() {
    assert!(matches!(
        Source::scope(|_| Ok::<_, ()>(())),
        Err(Error::Acquire(Acquire::Thread))
    ));
}
