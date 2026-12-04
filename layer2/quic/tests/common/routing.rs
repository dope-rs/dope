use dope_quic::runtime::mux::handler::writable;
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    proto::cid,
    runtime::{
        endpoint::config::Config,
        mux::handler::{self, Handler},
    },
    stream::release,
};
use o3::buffer::hold::evidence;
use std::{net::SocketAddr, pin::Pin};

pub const CONFIG: Config = Config {
    max_conns: 1,
    outgoing_capacity: 2,
    outgoing_bytes_capacity: 2400,
    packet_buffer_slots: 2,
    packet_buffer_bytes: 1200,
    cid_rotation: cid::Rotation::disabled(),
    opening_lifetime: None,
};

pub struct Capture;

impl<'d, const ID: u8> Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Capture {
    type Connection = ();
    type Writable = writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut Capture> {
    type Mode = evidence::Off;
}

impl<'d, 'peer, const ID: u8> events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Capture>
{
}
