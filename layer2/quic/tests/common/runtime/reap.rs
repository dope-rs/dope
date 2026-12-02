use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{id, scope::Access},
    errors,
    runtime::{endpoint::Endpoint, mux::handler},
    stream::{release, send::admit},
};
use o3::buffer::hold::{self, evidence};
use std::{net::SocketAddr, pin::Pin};

#[derive(Default)]
pub struct Events<'d, const ID: u8> {
    pub established: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub datagrams: Vec<(id::Handle<id::Driver<'d>, ID>, Vec<u8>)>,
    pub closed: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub released: Vec<(
        id::Handle<id::Driver<'d>, ID>,
        (admit::Source, hold::Charge, release::Cause),
    )>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Events<'d, ID> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<()> {
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut().established.push(handle);
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        data: Vec<u8>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut().datagrams.push((handle, data));
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        _: (),
        handle: id::Handle<id::Driver<'d>, ID>,
    ) {
        let this = self.get_mut();
        assert!(
            !this.closed.contains(&handle),
            "one close per admitted generation"
        );
        this.closed.push(handle);
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        panic!("unexpected native receive: {error:?}");
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut Events<'d, ID>> {
    type Mode = evidence::On;

    fn release(
        &mut self,
        handle: id::Handle<id::Driver<'d>, ID>,
        charge: hold::Charge,
        source: admit::Source,
        cause: release::Cause,
    ) {
        let this = self.as_mut().get_mut();
        assert!(
            !this.closed.contains(&handle),
            "payload release precedes close"
        );
        this.released.push((handle, (source, charge, cause)));
    }
}

impl<'d, 'peer, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Events<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        error: &rustls::Error,
    ) {
        panic!("unexpected certificate: {error:?}");
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Pair<'d> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, Events<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: Endpoint<'d, 1, Events<'d, 1>>,
}
