use crate::stream::retain;
use o3::buffer;
use o3::buffer::storage::provided::Mutable;
use std::net;
use dope::core::driver::schedule::clock;

use dope::manifold::network::datagram::packet;

use crate::conn::{id, wire::ingress::events};
use crate::runtime::mux::{auth, handler, router};
use crate::{errors, proto::epoch, stream};
use std::pin::Pin;

pub trait Input<'d>: stream::Recv {
    fn recv<
        'turn,
        const ID: u8,
        H,
        M,
        T: Mutable<'d, Account: retain::Retain<'d>> + buffer::raw::Store,
    >(
        router: Pin<&mut router::Router<'d, H, ID, Self, M>>,
        addr: net::SocketAddr,
        packet: packet::Packet<'turn, 'd, T>,
        keep: packet::Retainer<'d>,
        now: clock::Moment<'d>,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>,
        M: auth::Mode<'d, ID>;
}

impl<'d> Input<'d> for Vec<u8> {
    fn recv<
        'turn,
        const ID: u8,
        H,
        M,
        T: Mutable<'d, Account: retain::Retain<'d>> + buffer::raw::Store,
    >(
        router: Pin<&mut router::Router<'d, H, ID, Self, M>>,
        addr: net::SocketAddr,
        mut packet: packet::Packet<'turn, 'd, T>,
        _: packet::Retainer<'d>,
        now: clock::Moment<'d>,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>,
        M: auth::Mode<'d, ID>,
    {
        router.recv(now, addr, packet.as_mut())
    }
}

impl<'d, const ADAPTIVE: bool> Input<'d> for stream::RecvBuffer<'d, ADAPTIVE> {
    fn recv<
        'turn,
        const ID: u8,
        H,
        M,
        T: Mutable<'d, Account: retain::Retain<'d>> + buffer::raw::Store,
    >(
        router: Pin<&mut router::Router<'d, H, ID, Self, M>>,
        addr: net::SocketAddr,
        packet: packet::Packet<'turn, 'd, T>,
        keep: packet::Retainer<'d>,
        now: clock::Moment<'d>,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, ID, Self, M::Identity>,
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>,
        M: auth::Mode<'d, ID>,
    {
        let mux = router.project();
        mux.state.recv_input(
            mux.handler,
            mux.server.as_ref(),
            mux.retry.as_ref(),
            addr,
            packet,
            keep,
            now.into_raw(),
            epoch::WALL_CLOCK,
        )
    }
}
