use dope_manifold::worker;

/// what a protocol records for its test
#[derive(Default)]
pub(crate) struct Host<T>(pub(crate) T);

impl<T> worker::Host for Host<T> {
    type Log = dope_test::Told;
}
