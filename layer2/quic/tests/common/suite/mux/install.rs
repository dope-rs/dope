use crate::common::peer;
use dope_quic::{
    conn::{id, scope::Access},
    errors,
    runtime::mux::handler,
};
use std::{net::SocketAddr, pin::Pin};

#[derive(Default)]
pub struct Counter<'d, const ID: u8 = 0> {
    pub received: Option<errors::Receive>,
    pub created: usize,
    pub certificates: usize,
    pub handles: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub closed: Vec<id::Handle<id::Driver<'d>, ID>>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Counter<'d, ID> {
    type Connection = ();
    type Writable = handler::writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        let this = self.get_mut();
        this.created += 1;
        this.handles.push(handle);
        Ok(())
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        _: (),
        handle: id::Handle<id::Driver<'d>, ID>,
    ) {
        self.get_mut().closed.push(handle);
    }
    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().received.get_or_insert(error);
    }
}

impl<'d, const ID: u8> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Counter<'d, ID>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'d, 'peer, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut &mut Counter<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        _: &rustls::Error,
    ) {
        self.certificates += 1;
    }
}

pub fn initial(dcid: &[u8], scid: &[u8]) -> Result<Vec<u8>, peer::Wire> {
    peer::Initial::new(dcid, scid, 0).seal(&[0_u8; 1200])
}

pub fn unsupported(dcid: &[u8], scid: &[u8], len: usize) -> Vec<u8> {
    let mut wire = vec![0xc0];
    wire.extend_from_slice(&0xface_b00c_u32.to_be_bytes());
    wire.push(dcid.len() as u8);
    wire.extend_from_slice(dcid);
    wire.push(scid.len() as u8);
    wire.extend_from_slice(scid);
    wire.resize(len, 0);
    wire
}

pub fn negotiation(dcid: &[u8], scid: &[u8], versions: &[u32]) -> Vec<u8> {
    let mut wire = vec![0x80];
    wire.extend_from_slice(&0_u32.to_be_bytes());
    wire.push(dcid.len() as u8);
    wire.extend_from_slice(dcid);
    wire.push(scid.len() as u8);
    wire.extend_from_slice(scid);
    for version in versions {
        wire.extend_from_slice(&version.to_be_bytes());
    }
    wire
}
