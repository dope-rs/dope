use crate::runtime::endpoint::{Wire, udp};
use crate::wire::packet::long::retry;
use dope::core::driver::route;
pub mod pool;

use std::{marker, mem};

use crate::conn::{id, life::tls::clients};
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

impl<'d, 'tls, const ID: u8> Binding<'d, ID> for &'tls clients::Pool {
    type Mode = <Pooled<'tls> as Binding<'d, ID>>::Mode;
}

const _: () = assert!(mem::size_of::<Pooled<'static>>() == 0);

use crate::proto::{cid, datagram::Size};
use dope::manifold::network::datagram::socket;

pub(super) type SocketState<'d, const ID: u8, Q, U> =
    socket::raw::State<'d, route::KeyTag<ID>, Wire<Q, U>>;

pub struct Socket<'d, const ID: u8, H, B: stream::Recv, M, Q, U: udp::Protocol = udp::Off>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: Binding<'d, ID>,
{
    pub(super) datagram: SocketState<'d, ID, Q, U>,
    pub(super) udp: U,
    pub(super) rotation: cid::Schedule,
    pub(super) packet: Size,
    pub(super) state: router::HandlerState<'d, M::Mode, H, ID, B>,
    pub(super) server: Option<<M::Mode as auth::Mode<'d, ID>>::Server>,
    pub(super) retry: Option<retry::Key>,
}
