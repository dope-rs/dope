use dope_core::Backend;
use dope_sys::thread::signal::{Acquire, Error, Source};

#[test]
fn rejects_worker() {
    assert!(matches!(
        Source::<Backend>::scope(|_| Ok::<_, ()>(())),
        Err(Error::Acquire(Acquire::Thread))
    ));
}
