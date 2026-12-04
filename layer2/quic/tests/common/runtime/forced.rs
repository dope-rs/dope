use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use std::{
    cell::{Cell, OnceCell},
    net::SocketAddr,
    pin::Pin,
};

use dope::runtime::shutdown;
use dope_quic::{
    client::{self, protocol},
    conn::{
        id,
        scope::Access,
        stream::{Error, Event, SendOutcome},
        wire::ingress::events,
    },
    errors::{self, detail::Diagnostic},
    runtime::{
        endpoint::Endpoint,
        mux::handler::{self, writable},
    },
    stream::{
        release,
        send::{self, admit},
    },
    wire::stream::Id,
};
use o3::buffer::{
    hold::{self, evidence},
    resident, storage,
};

use crate::common::retry::traces::Immediate;

pub const PAYLOAD: &[u8] = b"retained until forced finalization";

#[derive(Debug)]
pub enum Unexpected {
    Connect(errors::Connect),
    Certificate(rustls::Error),
    Receive(errors::Receive),
    Diagnostic(Diagnostic),
    Datagram,
    Stream(Id),
    StreamEvent,
    Payload(storage::Zero),
    Open(Error),
    Allocate(storage::AllocError),
    StopMissing,
    Shutdown(shutdown::FireError),
}

#[derive(Default)]
pub struct Observed {
    pub ready: Cell<u8>,
    pub stop: Cell<Option<shutdown::Trigger>>,
    pub released: Cell<Option<(admit::Source, hold::Charge, release::Cause)>>,
    pub server_closed: Cell<bool>,
    pub client_closed: Cell<bool>,
    pub unexpected: OnceCell<(u8, Unexpected)>,
}

impl Observed {
    fn record(&self, domain: u8, event: Unexpected) {
        let _ = self.unexpected.set((domain, event));
    }

    fn ready(&self, domain: u8) {
        let ready = self.ready.get() + 1;
        self.ready.set(ready);
        if ready == 2 {
            match self.stop.take() {
                Some(stop) => {
                    if let Err(error) = stop.fire() {
                        self.record(domain, Unexpected::Shutdown(error));
                    }
                }
                None => self.record(domain, Unexpected::StopMissing),
            }
        }
    }
}

pub struct Server<'a>(pub &'a Observed);

impl<'d> handler::Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Server<'_> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        mut conn: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
        change: Change<<id::Driver<'d> as id::Temporal>::Observation>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                let stream = match conn.sender().open_bidi() {
                    Ok(stream) => stream,
                    Err(error) => {
                        self.0.record(0, Unexpected::Open(error));
                        self.0.ready(0);
                        return Disposition::Accept;
                    }
                };
                let payload = match storage::Shared::try_copy(PAYLOAD) {
                    Ok(payload) => payload,
                    Err(error) => {
                        self.0.record(0, Unexpected::Allocate(error));
                        self.0.ready(0);
                        return Disposition::Accept;
                    }
                };
                let payload = match storage::NonEmpty::try_new(
                    storage::Shared::<resident::State<'_>>::from(payload),
                ) {
                    Ok(payload) => payload,
                    Err(rejected) => {
                        let (_, error) = rejected.into_parts();
                        self.0.record(0, Unexpected::Payload(error));
                        self.0.ready(0);
                        return Disposition::Accept;
                    }
                };
                assert!(matches!(
                    conn.sender()
                        .try_send(stream.send(), send::Buffer::Retained(payload.into())),
                    SendOutcome::Accepted
                ));
                self.0.ready(0);
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        _: Self::Connection,
        _: id::Handle<id::Driver<'d>, 0>,
    ) {
        assert!(!self.0.server_closed.replace(true));
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut Server<'_>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.0.record(0, Unexpected::Receive(error));
            }
            _ => {}
        }
    }
}

impl<'d> release::Observer<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Server<'_>> {
    type Mode = evidence::On;

    fn release(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        [charge]: [hold::Charge; 1],
        source: admit::Source,
        cause: release::Cause,
    ) {
        assert!(!self.0.server_closed.get());
        assert!(
            self.0
                .released
                .replace(Some((source, charge, cause)))
                .is_none()
        );
    }
}

impl<I, P> events::Certificate<I, P> for Pin<&mut Server<'_>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.0.record(0, Unexpected::Certificate(error.clone()));
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<P> + '_)> {
        Some(self)
    }
}

impl<P> events::Packet<P> for Pin<&mut Server<'_>> {
    fn packet(&mut self, _: P, _: usize, error: &Diagnostic) {
        self.0.record(0, Unexpected::Diagnostic(error.clone()));
    }
}

pub struct Client<'a>(pub &'a Observed);

impl<'d> protocol::Protocol<'d> for Client<'_> {
    type Receive = Vec<u8>;
    type Writable = writable::Off;

    fn connect(self: Pin<&mut Self>, _: client::SlotScope<'_>) {
        self.0.ready(1);
    }

    fn close(self: Pin<&mut Self>, _: client::SlotScope<'_>) {
        assert!(!self.0.client_closed.replace(true));
    }

    fn failed(self: Pin<&mut Self>, _: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.0.record(1, Unexpected::Connect(error));
    }

    fn datagram(self: Pin<&mut Self>, _: client::SlotScope<'_>, _: Vec<u8>) {
        self.0.record(1, Unexpected::Datagram);
    }

    fn stream(self: Pin<&mut Self>, _: client::SlotScope<'_>, id: Id, _: Option<Vec<u8>>, _: bool) {
        self.0.record(1, Unexpected::Stream(id));
    }

    fn stream_event(self: Pin<&mut Self>, _: client::SlotScope<'_>, _: Event) {
        self.0.record(1, Unexpected::StreamEvent);
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.0.record(1, Unexpected::Receive(error));
    }

    fn notice<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        notice: protocol::Notice<'_, 'd, DOMAIN, Self::Receive>,
    ) {
        if let protocol::Notice::Diagnostic { detail, .. } = notice {
            self.0.record(1, Unexpected::Diagnostic(detail.clone()));
        }
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        error: &rustls::Error,
    ) {
        self.0
            .record(DOMAIN, Unexpected::Certificate(error.clone()));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, 'a> {
    #[pin]
    #[app]
    pub server: Endpoint<'d, 0, Server<'a>>,
    #[pin]
    #[app]
    pub client: client::Dialer<'d, 'd, 1, Client<'a>, Immediate>,
}
