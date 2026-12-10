use crate::common::{PooledClient, runtime::gso};
use dope::{
    core::{driver::schedule::clock, io::datagram::ReceiveError},
    manifold::network::datagram::{RejectCause, send},
};
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    errors,
    runtime::{
        endpoint::Endpoint,
        mux::handler::{self, writable},
    },
    stream::{RecvBuffer, release, send::admit},
};
use o3::buffer::hold::{self, evidence};
use std::{net::SocketAddr, pin::Pin};

#[derive(Default)]
pub struct Capture<'d> {
    pub received: Option<errors::Receive>,
    pub transmitted: Option<errors::Transmit<id::Driver<'d>, 0>>,
    pub receive_error: Option<ReceiveError>,
    pub rejected: Option<RejectCause>,
    pub failed: Option<send::Outcome>,
    pub ready: Option<id::Handle<id::Driver<'d>, 0>>,
    pub released: usize,
    pub certificates: Vec<String>,
}

impl Capture<'_> {
    fn settled(&mut self, outcome: &send::Outcome) {
        let failure = match outcome {
            send::Outcome::Sent(_) | send::Outcome::Shutdown => return,
            send::Outcome::Failed(error) => send::Outcome::Failed(*error),
            send::Outcome::GsoFailed(error) => send::Outcome::GsoFailed(*error),
            send::Outcome::Submit(error) => send::Outcome::Submit(*error),
        };
        self.failed.get_or_insert(failure);
    }
}

impl<'d> handler::Handler<'d, 0, RecvBuffer<'d>, id::Driver<'d>> for &mut Capture<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const STREAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, RecvBuffer<'d>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if let Change::Established(_) = change {
            self.get_mut().ready = Some(handle);
        }
        Disposition::Accept
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().received.get_or_insert(error);
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(
            interest,
            handler::Interest::Transmit | handler::Interest::Socket
        )
        .then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut &mut Capture<'d>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Transmit(error) => {
                self.get_mut().transmitted.get_or_insert(error);
            }
            SocketEvent::Receive(_, error) => {
                self.get_mut().receive_error.get_or_insert(error);
            }
            SocketEvent::Rejected(_, error) => {
                self.get_mut().rejected.get_or_insert(error);
            }
            SocketEvent::Settled(_, _, _, outcome, _, _) => {
                self.get_mut().settled(outcome);
            }
            _ => {}
        }
    }
}

impl<'d> release::Observer<id::Handle<id::Driver<'d>, 0>> for Pin<&mut &mut Capture<'d>> {
    type Mode = evidence::On;
    fn release(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        _: [hold::Charge; 1],
        _: admit::Source,
        _: release::Cause,
    ) {
        self.as_mut().get_mut().released += 1;
    }
}

impl<I, P> events::Certificate<I, P> for Pin<&mut &mut Capture<'_>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.as_mut()
            .get_mut()
            .certificates
            .push(format!("{error:?}"));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'events, 'd, 'pool> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'events mut Capture<'d>, RecvBuffer<'d>>,
    #[pin]
    #[app(control)]
    pub client: PooledClient<'d, 'pool, &'events mut gso::Events<'d, 1>>,
}
