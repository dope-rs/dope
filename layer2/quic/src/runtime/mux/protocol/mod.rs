pub(crate) mod control;
pub(crate) mod dgram;
pub(crate) mod dial;
pub(crate) mod recv;
pub mod rotation;

use std::{marker, pin};

use crate::{
    conn::id,
    runtime::{mux, routing},
    stream,
};
use mux::{auth, handler, router};

#[repr(transparent)]
pub struct Io<
    'a,
    'tls,
    'd,
    H,
    const DOMAIN: u8,
    B = Vec<u8>,
    A = auth::Pooled<'tls, routing::Plain, id::Static>,
> where
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
    A: auth::Mode<'d, DOMAIN>,
{
    pub(crate) mux: pin::Pin<&'a mut router::Router<'d, H, DOMAIN, B, A>>,
    lifetime: marker::PhantomData<&'tls ()>,
}

impl<'a, 'tls, 'd, H, const DOMAIN: u8, B, A> Io<'a, 'tls, 'd, H, DOMAIN, B, A>
where
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
    A: auth::Mode<'d, DOMAIN>,
{
    pub(crate) fn new(mux: pin::Pin<&'a mut router::Router<'d, H, DOMAIN, B, A>>) -> Self {
        Self {
            mux,
            lifetime: marker::PhantomData,
        }
    }
}
