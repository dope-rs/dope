use crate::runtime::endpoint::SocketState;

use o3::buffer;
use std::{marker, mem};

use crate::conn::{
    id,
    life::tls::{Pool, clients},
};
use crate::runtime::mux::{auth, handler, router};
use crate::runtime::routing;
use crate::stream;

/// Connection-local TLS auth owned by an endpoint.
#[derive(Clone, Copy, Default)]
pub struct Owned<R = routing::Plain>(marker::PhantomData<fn() -> R>);

/// External TLS auth borrowed for exactly `'tls`.
#[derive(Clone, Copy, Default)]
pub struct Pooled<'tls, R = routing::Plain> {
    lifetime: marker::PhantomData<&'tls ()>,
    route: marker::PhantomData<fn() -> R>,
}

#[doc(hidden)]
pub trait Binding<'d, const ID: u8> {
    type Mode: auth::Mode<'d, ID, Identity = id::Driver<'d>>;

    fn keys(&self) -> <Self::Mode as auth::Boundary>::Peer {
        Default::default()
    }
}

impl<'d, const ID: u8, R: routing::LocalRoute> Binding<'d, ID> for Owned<R> {
    type Mode = auth::Owned<R, id::Driver<'d>>;
}

impl<'d, 'tls, R, const ID: u8> Binding<'d, ID> for Pooled<'tls, R>
where
    R: routing::LocalRoute,
{
    type Mode = auth::Pooled<'tls, R, id::Driver<'d>>;
}

impl<'d, const ID: u8> Binding<'d, ID> for clients::Authority {
    type Mode = <Owned as Binding<'d, ID>>::Mode;
}

impl<'d, 'tls, const ID: u8> Binding<'d, ID> for &'tls Pool<clients::Authority> {
    type Mode = auth::Pooled<'tls, routing::Plain, id::Driver<'d>>;
}

impl<'d, 'tls, const ID: u8> Binding<'d, ID> for &'tls clients::Routes {
    type Mode = auth::Pooled<'tls, routing::Plain, id::Driver<'d>, true>;

    fn keys(&self) -> <Self::Mode as auth::Boundary>::Peer {
        self.cipher.as_ref()
    }
}

const _: () = assert!(mem::size_of::<Pooled<'static>>() == 0);

use crate::proto::{cid, datagram::Size};

pub struct Socket<'d, const ID: u8, H, B: stream::Recv, M, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: Binding<'d, ID>,
    Q: buffer::raw::Source,
{
    pub(super) datagram: SocketState<'d, ID, Q>,
    pub(super) rotation: cid::Schedule,
    pub(super) packet: Size,
    pub(super) state: router::State<'d, M::Mode, H::Connection, ID, B>,
    pub(super) server: Option<router::Server<'d, M::Mode, ID>>,
}
