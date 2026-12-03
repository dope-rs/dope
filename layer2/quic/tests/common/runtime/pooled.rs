use crate::common::runtime::Error;
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    proto::datagram::Sealed,
    runtime::{
        endpoint::{self, Endpoint, owner::Owned},
        mux::handler,
    },
    stream::release,
};
use std::{net::SocketAddr, pin::Pin};

pub struct Peer<'d, const ID: u8> {
    pub handle: Result<Option<id::Handle<id::Driver<'d>, ID>>, Error>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Peer<'d, ID> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const PULL_STREAMS: bool = true;
    const PULL_DATAGRAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        mut connection: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        _: clock::Moment<'d>,
    ) {
        let Ok(current) = &mut self.get_mut().handle else {
            return;
        };
        *current = Some(handle);
        if ID == 0 {
            let stream = connection.open_uni().expect("one stream credit");
            connection
                .send(stream, b"x")
                .expect("one byte of flow credit");
        }
    }

    fn packet_error(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: dope_quic::errors::Receive,
        _: usize,
    ) {
        let this = self.get_mut();
        if this.handle.is_ok() {
            this.handle = Err(Error::Receive(error));
        }
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Peer<'d, ID>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'peer, 'd, const ID: u8> events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut &mut Peer<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        error: &rustls::Error,
    ) {
        let this = self.as_mut().get_mut();
        if this.handle.is_ok() {
            this.handle = Err(Error::Certificate(error.clone()));
        }
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'events, 'd, 'pool> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'events mut Peer<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: Endpoint<
        'd,
        1,
        &'events mut Peer<'d, 1>,
        Vec<u8>,
        endpoint::Idle,
        Owned,
        endpoint::Native<'d, 1, &'events mut Peer<'d, 1>, Vec<u8>, Sealed<'pool>>,
    >,
}
