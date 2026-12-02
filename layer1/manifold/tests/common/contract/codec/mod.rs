use std::mem;

use dope_manifold::client::session::codec::{Codec, staging::Buffered, storage::Edit};
use o3::{
    buffer,
    buffer::{resident, resident::staging},
};

pub mod errors;

/// A zero-sized codec that never completes a frame within `N` bytes.
///
/// EOF rejects any partial input.
#[derive(Clone, Copy, Default)]
pub struct Pending<const N: usize = 1>;

impl<const N: usize> Codec for Pending<N> {
    type State<'d> = ();
    type Storage<S> = S;
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        let limit = N.max(1);
        staging::Plan::new(limit, limit)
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

/// A zero-sized codec that treats every inbound byte as a protocol failure.
#[derive(Clone, Copy, Default)]
pub struct Outbound;

impl Codec for Outbound {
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

const _: () = {
    assert!(mem::size_of::<Pending<1>>() == 0);
    assert!(mem::size_of::<Outbound>() == 0);
};
