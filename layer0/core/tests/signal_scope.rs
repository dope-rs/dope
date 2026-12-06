use dope_core::Backend;
use dope_sys::thread::signal::{Acquire, Error, Source};

fn main() {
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
