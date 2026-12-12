use crate::{
    conn::{id, wire::ingress::events},
    errors,
    runtime::{
        mux::{
            auth, handler,
            router::{Router, ingress},
        },
        receive::Input,
    },
    stream,
};
use dope::core::driver::route::KeyTag;
use dope::manifold::network::datagram::socket;
use o3::buffer;
use std::{net, pin::Pin, time};

/// Selects copied or retained packet admission without runtime dispatch.
pub trait Storage<'d>: Input<'d> {
    fn receive<const ID: u8, H, M>(
        router: Pin<&mut Router<'d, H, ID, Self, M>>,
        from: net::SocketAddr,
        input: crate::Inbound<'_, 'd, ID>,
        socket: &socket::raw::State<'d, KeyTag<ID>, impl buffer::raw::Source>,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        M: auth::Mode<'d, ID>,
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>;
}

impl<'d> Storage<'d> for Vec<u8> {
    fn receive<const ID: u8, H, M>(
        router: Pin<&mut Router<'d, H, ID, Self, M>>,
        from: net::SocketAddr,
        mut input: crate::Inbound<'_, 'd, ID>,
        _: &socket::raw::State<'d, KeyTag<ID>, impl buffer::raw::Source>,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        M: auth::Mode<'d, ID>,
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>,
    {
        ingress::receive(router.project(), from, input.as_mut(), (), now)
    }
}

impl<'d, const ADAPTIVE: bool> Storage<'d> for stream::RecvBuffer<'d, ADAPTIVE> {
    fn receive<const ID: u8, H, M>(
        router: Pin<&mut Router<'d, H, ID, Self, M>>,
        from: net::SocketAddr,
        input: crate::Inbound<'_, 'd, ID>,
        socket: &socket::raw::State<'d, KeyTag<ID>, impl buffer::raw::Source>,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        M: auth::Mode<'d, ID>,
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>,
    {
        let keep = socket.retainer();
        ingress::receive(router.project(), from, input, keep, now)
    }
}
