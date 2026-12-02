use o3::buffer::hold::evidence;

use crate::stream::{release, send::admit};

pub trait Sink<I = ()> {
    type Mode: release::Mode;

    fn release(
        &mut self,
        _identity: I,
        _proof: <Self::Mode as evidence::Mode>::Projection,
        _source: admit::Source,
        _cause: release::Cause,
    ) {
    }
}

impl Sink for () {
    type Mode = evidence::Off;
}
