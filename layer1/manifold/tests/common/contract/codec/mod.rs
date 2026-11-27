use std::{mem, ops};

use dope_manifold::client::session::codec::{
    Codec,
    staging::Buffered,
    storage::Edit,
};
use o3::{
    buffer,
    buffer::{hold, resident, resident::staging, storage::range},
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

pub struct Cursor(pub(crate) [u8; 5]);

impl buffer::Source for Cursor {
    type View<'input> = &'input [u8];

    fn remaining(&self) -> usize {
        self.0.len()
    }
}

// SAFETY: immutable fixture views preserve their selected ranges; default retention copies them exactly.
unsafe impl<'d> hold::raw::Retain<'d> for Cursor {}
// SAFETY: the array and its initialized range remain unchanged through a shared loan.
unsafe impl buffer::raw::Source for Cursor {}

impl buffer::Cursor for Cursor {
    fn select<'input>(view: buffer::View<'input, Self>) -> Self::View<'input> {
        view.as_slice()
    }

    fn try_get<'input>(
        &'input self,
        range: ops::Range<usize>,
    ) -> Result<Self::View<'input>, range::Error> {
        self.0.as_slice().try_get(range)
    }
}

impl AsRef<[u8]> for Cursor {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}
