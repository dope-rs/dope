use std::{io::Write, net::SocketAddr, pin::Pin, process::ExitCode};

use dope::core::{
    Errno,
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, Report},
    },
    driver::schedule::clock,
    ring::{Engine, Spec},
};
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    errors,
    runtime::{
        endpoint::{self, owner},
        mux::{Disposition, handler, handler::writable::Off},
    },
    stream::{self, release},
};
use o3::buffer::hold::evidence;

use crate::{Output, duplicate};

type Port<'d, const ID: u8, B = Vec<u8>> = endpoint::Endpoint<
    'd,
    ID,
    endpoint::Bundle<Peer, endpoint::Idle, owner::Owned, endpoint::Native<'d, ID, Peer, B>>,
>;

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub(super) struct Peers<'d> {
    #[pin]
    #[app(control)]
    pub(super) server: Port<'d, 0, stream::RecvBuffer<'d, false>>,
    #[pin]
    #[app(control)]
    pub(super) client: Port<'d, 1>,
}

#[derive(Default)]
pub(super) struct Peer {
    pub(super) ready: bool,
    pub(super) received: bool,
    pub(super) error: Option<ExitCode>,
}

impl<'d, const ID: u8, B: stream::Recv> handler::Handler<'d, ID, B> for Peer {
    type Connection = ();
    type Writable = Off;
    const ESTABLISHED: bool = true;

    fn create<'s>(
        self: Pin<&'s mut Self>,
        _: Access<'s, 'd, ID, B>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'s>(
        self: Pin<&'s mut Self>,
        _: &'s mut (),
        _: Access<'s, 'd, ID, B>,
        _: id::Handle<id::Driver<'d>, ID>,
        change: handler::Change<clock::Moment<'d>>,
    ) -> Disposition {
        self.get_mut().ready = matches!(change, handler::Change::Established(_));
        Disposition::Accept
    }

    fn datagram<'s>(
        self: Pin<&'s mut Self>,
        _: &'s mut (),
        _: Access<'s, 'd, ID, B>,
        _: id::Handle<id::Driver<'d>, ID>,
        data: B,
        _: clock::Moment<'d>,
    ) {
        let peer = self.get_mut();
        match duplicate(Output::Stdout).and_then(|mut file| file.write_all(data.as_ref())) {
            Ok(()) => peer.received = true,
            Err(error) => peer.error = Some(super::fail(error)),
        }
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().error = Some(super::fail(error));
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut Peer> {
    type Mode = evidence::Off;
}

impl<I, P> events::Certificate<I, P> for Pin<&mut Peer> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.as_mut().get_mut().error = Some(super::fail(error));
    }
}

pub(super) struct Retirement(pub(super) Result<(), ExitCode>);

impl Report for Retirement {
    type Event = <Engine as Spec>::Reported;

    fn report(&mut self, event: Self::Event) {
        match event {
            Reclaimed::Shutdown
            | Reclaimed::RecvRoute { result: Ok(_), .. }
            | Reclaimed::RecvRoute {
                result: Err(Errno::CANCELED),
                flow: Flow::Last,
                ..
            } => {}
            event => self.0 = Err(super::fail(event)),
        }
    }
}
