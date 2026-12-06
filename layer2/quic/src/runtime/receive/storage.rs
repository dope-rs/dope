use crate::{
    conn::{
        id,
        wire::ingress::{Policy, events},
    },
    errors,
    runtime::{
        mux::{
            auth, handler,
            router::{Router, ingress},
        },
        receive::Input,
    },
};
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use o3::base::Either;
use std::{net, pin::Pin, time};

/// Selects copied or retained packet admission without runtime dispatch.
pub trait Storage<'d>: Input<'d> {
    fn receive<const ID: u8, H, M>(
        router: Pin<&mut Router<'d, H, ID, Self, M>>,
        from: net::SocketAddr,
        input: Packet<'_, 'd>,
        keep: Retainer<'d>,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        M: auth::Mode<'d, ID>,
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>;
}

impl<'d, B: Input<'d>> Storage<'d> for B
where
    B::Commit: for<'turn> Policy<Packet<'turn, 'd>, B>,
{
    fn receive<const ID: u8, H, M>(
        router: Pin<&mut Router<'d, H, ID, Self, M>>,
        from: net::SocketAddr,
        mut input: Packet<'_, 'd>,
        keep: Retainer<'d>,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        M: auth::Mode<'d, ID>,
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>,
    {
        let router = router.project();
        match B::source(&mut input, keep) {
            Either::Left(bytes) => ingress::receive(router, from, bytes, (), now),
            Either::Right(policy) => ingress::receive(router, from, input, policy, now),
        }
    }
}
