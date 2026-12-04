use crate::common::runtime::Error;
use dope::core::driver::schedule::clock;
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::runtime::mux::handler::writable;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    proto::datagram::Sealed,
    runtime::{
        endpoint::{self, Endpoint, owner::Owned},
        mux::handler,
    },
    stream::release,
};
use o3::buffer::hold::evidence;
use std::{pin::Pin};

pub struct Peer<'d, const ID: u8> {
    pub handle: Result<Option<id::Handle<id::Driver<'d>, ID>>, Error>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Peer<'d, ID> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const STREAMS: Delivery = Delivery::Pull;
    const DATAGRAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        mut conn: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                let this = self.get_mut();
                if this.handle.is_err() {
                    return Disposition::Accept;
                }
                this.handle = if ID == 0 {
                    conn.sender()
                        .open_uni()
                        .and_then(|stream| conn.sender().send(stream, b"x"))
                        .map(|()| Some(handle))
                        .map_err(Error::Stream)
                } else {
                    Ok(Some(handle))
                };
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd, const ID: u8> Observe<SocketEvent<'event, id::Driver<'d>, ID>>
    for Pin<&mut &mut Peer<'d, ID>>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, ID>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                let this = self.get_mut();
                if this.handle.is_ok() {
                    this.handle = Err(Error::Receive(error));
                }
            }
            _ => {}
        }
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Peer<'d, ID>>
{
    type Mode = evidence::Off;
}

impl<'d, I, P, const ID: u8> events::Certificate<I, P> for Pin<&mut &mut Peer<'d, ID>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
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
