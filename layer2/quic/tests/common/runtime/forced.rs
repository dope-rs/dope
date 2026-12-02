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
        stream::{Event, SendOutcome},
        wire::ingress::events,
    },
    errors,
    runtime::{
        endpoint::Endpoint,
        mux::handler::{self, writable},
    },
    stream::{
        self,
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
    Diagnostic(errors::detail::Diagnostic),
    Datagram,
    Stream(Id),
    StreamEvent,
    Payload(storage::Zero),
}

#[derive(Default)]
pub struct Observed {
    pub ready: Cell<u8>,
    pub stop: Cell<Option<shutdown::Trigger>>,
    pub released: Cell<Option<(admit::Source, hold::Charge, stream::release::Cause)>>,
    pub server_closed: Cell<bool>,
    pub client_closed: Cell<bool>,
    pub unexpected: OnceCell<(u8, Unexpected)>,
}

impl Observed {
    fn record(&self, domain: u8, event: Unexpected) {
        self.unexpected.get_or_init(|| (domain, event));
    }

    fn ready(&self) {
        let ready = self.ready.get() + 1;
        self.ready.set(ready);
        if ready == 2 {
            self.stop
                .take()
                .expect("shutdown trigger")
                .fire()
                .expect("shutdown signal");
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
    ) -> Option<Self::Connection> {
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        mut conn: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
        _: <id::Driver<'d> as id::Temporal>::Observation,
    ) {
        let stream = conn.open_bidi().expect("one peer stream");
        let payload = storage::Shared::try_copy(PAYLOAD).expect("retained payload");
        let payload = match storage::NonEmpty::try_new(storage::Shared::<resident::State<'_>>::from(payload)) {
            Ok(payload) => payload,
            Err(rejected) => {
                let (_, error) = rejected.into_parts();
                self.0.record(0, Unexpected::Payload(error));
                self.0.ready();
                return;
            }
        };
        assert!(matches!(
            conn.try_send(stream.send(), send::Buffer::Retained(payload.into())),
            SendOutcome::Accepted
        ));
        self.0.ready();
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        _: Self::Connection,
        _: id::Handle<id::Driver<'d>, 0>,
    ) {
        assert!(!self.0.server_closed.replace(true));
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.0.record(0, Unexpected::Receive(error));
    }
}

impl<'d> stream::release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Server<'_>> {
    type Mode = evidence::On;

    fn release(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        charge: hold::Charge,
        source: admit::Source,
        cause: stream::release::Cause,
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

impl<'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut Server<'_>>
{
    const DIAGNOSTICS: bool = true;

    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        _: &'peer SocketAddr,
        error: &rustls::Error,
    ) {
        self.0.record(0, Unexpected::Certificate(error.clone()));
    }

    fn diagnostic(&mut self, _: &'peer SocketAddr, _: usize, error: &errors::detail::Diagnostic) {
        self.0.record(0, Unexpected::Diagnostic(error.clone()));
    }
}

pub struct Client<'a>(pub &'a Observed);

impl<'d> protocol::Protocol<'d> for Client<'_> {
    type Receive = Vec<u8>;
    type Writable = writable::Off;

    fn connect(self: Pin<&mut Self>, _: client::SlotScope<'_>) {
        self.0.ready();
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

    fn diagnostic(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: &errors::detail::Diagnostic,
        _: usize,
    ) {
        self.0.record(1, Unexpected::Diagnostic(error.clone()));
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
