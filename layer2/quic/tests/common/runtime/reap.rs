use crate::common::runtime::Error;
use dope::core::driver::schedule::clock;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    runtime::{
        endpoint::Endpoint,
        mux::handler::{self, writable},
    },
    stream::{release, send::admit},
};
use o3::buffer::hold::{self, evidence};
use std::{pin::Pin};

#[derive(Default)]
pub struct Events<'d, const ID: u8> {
    pub failure: Option<Error>,
    pub established: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub datagrams: Vec<(id::Handle<id::Driver<'d>, ID>, Vec<u8>)>,
    pub closed: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub released: Vec<(
        id::Handle<id::Driver<'d>, ID>,
        (admit::Source, hold::Charge, release::Cause),
    )>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Events<'d, ID> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                self.get_mut().established.push(handle);
            }
            _ => {}
        }
        Disposition::Accept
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

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd, const ID: u8> Observe<SocketEvent<'event, id::Driver<'d>, ID>>
    for Pin<&mut &mut Events<'d, ID>>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, ID>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.get_mut().failure.get_or_insert(Error::Receive(error));
            }
            _ => {}
        }
    }
}

impl<'d, const ID: u8> release::Observer<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Events<'d, ID>>
{
    type Mode = evidence::On;

    fn release(
        &mut self,
        handle: id::Handle<id::Driver<'d>, ID>,
        [charge]: [hold::Charge; 1],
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

impl<'d, I, P, const ID: u8> events::Certificate<I, P> for Pin<&mut &mut Events<'d, ID>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.as_mut()
            .get_mut()
            .failure
            .get_or_insert(Error::Certificate(error.clone()));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Pair<'a, 'd> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'a mut Events<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: Endpoint<'d, 1, &'a mut Events<'d, 1>>,
}
