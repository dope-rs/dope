use dope_core::platform::signal::{Acquire, Error, Source};

fn main() {
    assert!(matches!(
        Source::scope(|_| {
            assert!(matches!(
                Source::scope(|_| Ok::<_, ()>(())),
                Err(Error::Acquire(Acquire::Busy))
            ));
            Err::<(), _>(7)
        }),
        Err(Error::Run(7))
    ));
    Source::scope(|_| Ok::<_, ()>(())).expect("released signal scope");
}
