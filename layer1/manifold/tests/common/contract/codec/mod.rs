use std::{mem, task::Poll};

use dope_core::driver::route::KeyTag;
use dope_manifold::{
    app::receive::Failure,
    client::{
        close,
        session::{
            Connection, Parser,
            codec::{Codec, staging::Buffered, storage::Edit},
            response::work::Admission,
        },
    },
    network::wire,
};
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

impl<const N: usize> Pending<N> {
    pub fn try_decode<'w, 'd: 'w, W: wire::Spec + 'd>(
        input: &mut Connection<'w, 'd, KeyTag<0>, impl Parser<'w, 'd, W, Codec = Self>, W>,
        work: &mut impl Admission,
    ) -> Result<bool, Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let next = input.wait(None);
        input.direct();
        next
    }

    pub fn poll_eof<'w, 'd: 'w, W: wire::Spec + 'd>(
        &self,
        input: &mut Connection<'w, 'd, KeyTag<0>, impl Parser<'w, 'd, W, Codec = Self>, W>,
        work: &mut impl Admission,
        close: &impl close::Request,
    ) -> Poll<()> {
        let grant = input.admit(work);
        if grant.is_ready() {
            if !input.parts().0.as_ref().is_empty() {
                close.request(close::Directive::reconnect(close::Reason::Protocol));
            }
            input.clear(self);
        }
        grant
    }
}

impl<const N: usize> Codec for Pending<N> {
    type State<'d> = ();
    type Storage<S> = S;
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        let limit = N.max(1);
        staging::Plan::new(limit, limit)
    }

    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (S, ()) {
        (source, ())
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

    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (S, ()) {
        (source, ())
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
