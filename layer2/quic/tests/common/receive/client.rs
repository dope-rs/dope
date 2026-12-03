use crate::common::{retry::traces::Immediate, runtime::Error};
use dope::core::driver::schedule::clock;
use dope_quic::{
    client::{self, auth, protocol},
    conn::{id, scope, stream},
    errors,
    runtime::{
        endpoint::Endpoint,
        mux::handler::{self, writable},
    },
    stream::RecvBuffer,
    wire::stream::Id,
};
use o3::buffer::hold::evidence;
use std::{net::SocketAddr, pin::Pin};

pub const PREFIX: &[u8; 7] = b"prefix!";
pub const SUFFIX: &[u8; 7] = b"suffix!";
pub const RESET: [errors::Code; 2] = [errors::Code::from_u8(0x91), errors::Code::from_u8(0xa1)];
pub const STOPPED: [errors::Code; 2] = [errors::Code::from_u8(0x92), errors::Code::from_u8(0xa2)];

#[derive(Default)]
pub struct Server<'d, const DOMAIN: u8> {
    pub connected: Vec<id::Handle<id::Driver<'d>, DOMAIN>>,
    pub error: Option<Error>,
}

impl<'d, const DOMAIN: u8> handler::Handler<'d, DOMAIN, Vec<u8>, id::Driver<'d>>
    for &mut Server<'d, DOMAIN>
{
    type Connection = id::Handle<id::Driver<'d>, DOMAIN>;
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, DOMAIN, Vec<u8>>,
        handle: Self::Connection,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(handle)
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        stored: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, Vec<u8>>,
        handle: Self::Connection,
        _: clock::Moment<'d>,
    ) {
        assert_eq!(*stored, handle);
        self.get_mut().connected.push(handle);
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().error.get_or_insert(Error::Receive(error));
    }
}

impl<'d, const DOMAIN: u8> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>
    for Pin<&mut &mut Server<'d, DOMAIN>>
{
    type Mode = evidence::Off;
}

impl<'d, 'peer, const DOMAIN: u8>
    dope_quic::conn::wire::ingress::events::Sink<
        id::Handle<id::Driver<'d>, DOMAIN>,
        &'peer SocketAddr,
    > for Pin<&mut &mut Server<'d, DOMAIN>>
{
    const DIAGNOSTICS: bool = true;

    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: &'peer SocketAddr,
        error: &rustls::Error,
    ) {
        self.as_mut()
            .get_mut()
            .error
            .get_or_insert_with(|| Error::Certificate(error.clone()));
    }

    fn diagnostic(&mut self, _: &'peer SocketAddr, _: usize, error: &errors::detail::Diagnostic) {
        self.as_mut()
            .get_mut()
            .error
            .get_or_insert_with(|| Error::Diagnostic(error.clone()));
    }
}

#[derive(Default)]
pub struct DatagramPull {
    pub connected: usize,
    pub streams: usize,
    pub error: Option<Error>,
    pub terminal: Option<stream::Event>,
}

impl<'d> protocol::Protocol<'d> for &mut DatagramPull {
    type Writable = writable::Off;
    type Receive = Vec<u8>;
    const DATAGRAMS: protocol::Datagrams = protocol::Datagrams::Pull;

    fn connect<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {
        self.get_mut().connected += 1;
    }

    fn failed(self: Pin<&mut Self>, _: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.get_mut().error.get_or_insert(Error::Connect(error));
    }

    fn datagram<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>, _: Vec<u8>) {
        self.get_mut().error.get_or_insert(Error::PushDatagram);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Id,
        data: Option<Vec<u8>>,
        end: bool,
    ) {
        if let Some(data) = data {
            assert_eq!(data, b"stream");
            self.get_mut().streams += 1;
        }
        assert!(!end, "stream remains open during retained datagrams");
    }

    fn stream_event<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        event: stream::Event,
    ) {
        self.get_mut().terminal.get_or_insert(event);
    }

    fn close<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {}

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().error.get_or_insert(Error::Receive(error));
    }

    fn diagnostic(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: &errors::detail::Diagnostic,
        _: usize,
    ) {
        self.get_mut()
            .error
            .get_or_insert_with(|| Error::Diagnostic(error.clone()));
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        error: &rustls::Error,
    ) {
        self.get_mut()
            .error
            .get_or_insert_with(|| Error::Certificate(error.clone()));
    }
}

#[derive(Default)]
pub struct StreamPull {
    pub connected: u8,
    pub error: Option<Error>,
    pub terminal: Option<stream::Event>,
}

impl<'d> protocol::Protocol<'d> for &mut StreamPull {
    type Writable = writable::Off;
    type Receive = RecvBuffer<'d>;
    const DATAGRAMS: protocol::Datagrams = protocol::Datagrams::Pull;
    const STREAMS: protocol::Streams = protocol::Streams::Pull;

    fn connect<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        assert!(slot.id().index() < 2);
        let bit = 1 << slot.id().index();
        let this = self.get_mut();
        assert_eq!(this.connected & bit, 0, "one connect per source");
        this.connected |= bit;
    }

    fn failed(self: Pin<&mut Self>, _: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.get_mut().error.get_or_insert(Error::Connect(error));
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Self::Receive,
    ) {
        self.get_mut().error.get_or_insert(Error::PushDatagram);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Id,
        _: Option<Self::Receive>,
        _: bool,
    ) {
        self.get_mut().error.get_or_insert(Error::PushStream);
    }

    fn stream_event<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        event: stream::Event,
    ) {
        self.get_mut().terminal.get_or_insert(event);
    }

    fn close<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {}

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().error.get_or_insert(Error::Receive(error));
    }

    fn diagnostic(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: &errors::detail::Diagnostic,
        _: usize,
    ) {
        self.get_mut()
            .error
            .get_or_insert_with(|| Error::Diagnostic(error.clone()));
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        error: &rustls::Error,
    ) {
        self.get_mut()
            .error
            .get_or_insert_with(|| Error::Certificate(error.clone()));
    }
}

#[derive(Default)]
pub struct StreamPush {
    pub active: Option<client::AttemptId>,
    pub bytes: Vec<Vec<u8>>,
    pub connects: Vec<Option<client::AttemptId>>,
    pub owners: Vec<(Option<client::AttemptId>, client::AttemptId)>,
    pub terminals: Vec<(client::AttemptId, stream::Event)>,
    pub ends: Vec<(client::AttemptId, Id, bool, usize)>,
    pub error: Option<Error>,
}

impl<'d> protocol::Protocol<'d> for &mut StreamPush {
    type Writable = writable::Off;
    type Receive = RecvBuffer<'d>;

    fn connect<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        let this = self.get_mut();
        this.connects.push(this.active.replace(slot.attempt_id()));
    }

    fn failed(self: Pin<&mut Self>, _: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.get_mut().error.get_or_insert(Error::Connect(error));
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Self::Receive,
    ) {
        self.get_mut().error.get_or_insert(Error::PushDatagram);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        id: Id,
        data: Option<Self::Receive>,
        end: bool,
    ) {
        let this = self.get_mut();
        this.owners.push((this.active, slot.attempt_id()));
        let present = data.is_some();
        if let Some(data) = data {
            this.bytes.push(data.as_ref().to_vec());
        }
        if end {
            this.ends
                .push((slot.attempt_id(), id, present, this.bytes.len()));
        }
    }

    fn stream_event<'scope>(
        self: Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        event: stream::Event,
    ) {
        let this = self.get_mut();
        this.owners.push((this.active, slot.attempt_id()));
        this.terminals.push((slot.attempt_id(), event));
    }

    fn close<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        let this = self.get_mut();
        this.owners.push((this.active.take(), slot.attempt_id()));
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().error.get_or_insert(Error::Receive(error));
    }

    fn diagnostic(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: &errors::detail::Diagnostic,
        _: usize,
    ) {
        self.get_mut()
            .error
            .get_or_insert_with(|| Error::Diagnostic(error.clone()));
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        error: &rustls::Error,
    ) {
        self.get_mut()
            .error
            .get_or_insert_with(|| Error::Certificate(error.clone()));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct DatagramApp<'events, 'd> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'events mut Server<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: client::Dialer<'d, 'd, 1, &'events mut DatagramPull, Immediate, auth::Owned>,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct StreamApp<'events, 'd> {
    #[pin]
    #[app(control)]
    pub first: Endpoint<'d, 0, &'events mut Server<'d, 0>>,
    #[pin]
    #[app(control)]
    pub second: Endpoint<'d, 2, &'events mut Server<'d, 2>>,
    #[pin]
    #[app(control)]
    pub client: client::Dialer<'d, 'd, 1, &'events mut StreamPull, Immediate, auth::Owned>,
}
