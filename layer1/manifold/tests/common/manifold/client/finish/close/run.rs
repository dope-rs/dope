use dope_manifold::client::{
    close::Reason,
    session::codec::{Codec, staging::Buffered, storage::Edit},
};
use o3::{buffer, buffer::resident::{self, staging}};

pub struct Exhausted;

impl Codec for Exhausted {
    type State<'d> = ();
    type Storage<S> = S;
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(1, 1)
    }

    fn state<'d>(&self, _: resident::Budget<'d>) {}
    fn storage<'d, S>(&self, source: S, _: &()) -> S {
        source
    }
    fn source<S: buffer::raw::Source>(storage: &S) -> &S {
        storage
    }
    fn edit<S>(storage: &mut S) -> Edit<'_, S> {
        Edit::new(storage)
    }
}

pub struct Run<C, E> {
    pub codec: C,
    pub error: Option<E>,
    pub reason: Reason,
}
