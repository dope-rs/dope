use dope_quic::{conn::wire::ingress::events, runtime::mux::handler::writable, stream::release};
use dope_quic::{
    conn::{id, scope::Access},
    errors,
    runtime::mux::handler,
};
use o3::buffer::hold::evidence;
use std::{net::SocketAddr, pin::Pin};

#[derive(Default)]
pub struct Counter<'d, const ID: u8 = 0> {
    pub received: Option<errors::Receive>,
    pub created: usize,
    pub certificates: usize,
    pub closed: Vec<id::Handle<id::Driver<'d>, ID>>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Counter<'d, ID> {
    type Connection = ();
    type Writable = writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        let this = self.get_mut();
        this.created += 1;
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

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Counter<'d, ID>>
{
    type Mode = evidence::Off;
}

impl<I, P, const ID: u8> events::Certificate<I, P> for Pin<&mut &mut Counter<'_, ID>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.certificates += 1;
    }
}
