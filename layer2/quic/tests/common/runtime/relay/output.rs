use crate::common::runtime::relay;
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::runtime::mux::handler::writable;
use dope_quic::stream::release;
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    proto::datagram::Sealed,
    runtime::{
        endpoint::{self, owner},
        mux::handler,
        routing,
    },
    stream,
};
use o3::buffer::hold::evidence;
use std::{net::SocketAddr, pin::Pin};

#[pin_project::pin_project]
pub struct Client<'d> {
    pub handle: Option<id::Handle<id::Driver<'d>, 1>>,
}

impl<'d> handler::Handler<'d, 1, Vec<u8>, id::Driver<'d>> for Client<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const STREAMS: Delivery = Delivery::Pull;
    const DATAGRAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _conn: Access<'scope, 'd, 1, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 1>,
    ) -> Result<Self::Connection, handler::Rejected> {
        *self.project().handle = Some(handle);
        Ok(())
    }
}

impl<'h, 'd> release::Sink<id::Handle<id::Driver<'d>, 1>> for Pin<&'h mut Client<'d>> {
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 1>, &'peer SocketAddr>
    for Pin<&'h mut Client<'d>>
{
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'events, 'd, 'tls, 'pool> {
    #[pin]
    #[app(control)]
    pub server: endpoint::Endpoint<
        'd,
        0,
        &'events mut relay::Events<'d>,
        stream::RecvBuffer<'d>,
        endpoint::Idle,
        owner::Pooled<'tls, routing::SingleRoute>,
        endpoint::Native<
            'd,
            0,
            &'events mut relay::Events<'d>,
            stream::RecvBuffer<'d>,
            Sealed<'pool>,
        >,
    >,
    #[pin]
    #[app(control)]
    pub client: endpoint::Endpoint<'d, 1, Client<'d>>,
}
