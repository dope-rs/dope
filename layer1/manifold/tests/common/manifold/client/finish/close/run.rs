use dope_manifold::client::{
    close::Reason,
    session::codec::{Codec, staging::Buffered},
};
use o3::buffer::resident::{self, staging};

pub struct Exhausted;

impl Codec for Exhausted {
    type State<'d> = ();
    type Storage<S> = S;
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(1, 1)
    }

    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (S, ()) {
        (source, ())
    }
}

pub struct Run<C, E> {
    pub codec: C,
    pub error: Option<E>,
    pub reason: Reason,
}
