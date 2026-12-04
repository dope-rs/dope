use crate::common::{retry::traces::Immediate, runtime::Error};
use dope::core::driver::schedule::clock;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    client::{self, protocol},
    conn::{Epoch, id, output::Egress, scope, stream, wire::ingress::events},
    errors::{self, detail::Diagnostic},
    runtime::{
        endpoint::Endpoint,
        mux::handler::{self, writable},
        receive::{self, Storage},
    },
    stream::{RecvBuffer, release},
    wire::stream::Id,
};
use o3::buffer::hold::evidence;
use std::{marker::PhantomData, net::SocketAddr, pin::Pin};

pub const PREFIX: &[u8; 7] = b"prefix!";
pub const SUFFIX: &[u8; 7] = b"suffix!";
pub const RESET: [errors::Code; 2] = [errors::Code::from_u8(0x91), errors::Code::from_u8(0xa1)];
pub const STOPPED: [errors::Code; 2] = [errors::Code::from_u8(0x92), errors::Code::from_u8(0xa2)];

pub(crate) fn is_datagram_idle(output: &Egress) -> bool {
    output.datagrams.is_empty() && output.recovery.packet_journals.count(Epoch::Application) == 0
}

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

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        stored: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, Vec<u8>>,
        handle: Self::Connection,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                assert_eq!(*stored, handle);
                self.get_mut().connected.push(handle);
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, DOMAIN>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd, const DOMAIN: u8> Observe<SocketEvent<'event, id::Driver<'d>, DOMAIN>>
    for Pin<&mut &mut Server<'d, DOMAIN>>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, DOMAIN>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.get_mut().error.get_or_insert(Error::Receive(error));
            }
            _ => {}
        }
    }
}

impl<'d, const DOMAIN: u8> release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>
    for Pin<&mut &mut Server<'d, DOMAIN>>
{
    type Mode = evidence::Off;
}

impl<'d, I, P, const DOMAIN: u8> events::Certificate<I, P> for Pin<&mut &mut Server<'d, DOMAIN>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.as_mut()
            .get_mut()
            .error
            .get_or_insert_with(|| Error::Certificate(error.clone()));
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<P> + '_)> {
        Some(self)
    }
}

impl<'d, P, const DOMAIN: u8> events::Packet<P> for Pin<&mut &mut Server<'d, DOMAIN>> {
    fn packet(&mut self, _: P, _: usize, error: &Diagnostic) {
        self.as_mut()
            .get_mut()
            .error
            .get_or_insert_with(|| Error::Diagnostic(error.clone()));
    }
}

pub trait Streams<'d> {
    type Buffer: Storage<'d>;
    const MODE: handler::Delivery;

    fn delivered(&mut self, data: Option<Self::Buffer>, end: bool) -> Result<(), Error>;
}

impl<'d, R: receive::Policy> Streams<'d> for PhantomData<R> {
    type Buffer = R::Buffer<'d>;
    const MODE: handler::Delivery = handler::Delivery::Pull;

    fn delivered(&mut self, _: Option<Self::Buffer>, _: bool) -> Result<(), Error> {
        Err(Error::PushStream)
    }
}

impl<'d> Streams<'d> for usize {
    type Buffer = Vec<u8>;
    const MODE: handler::Delivery = handler::Delivery::Push;

    fn delivered(&mut self, data: Option<Vec<u8>>, end: bool) -> Result<(), Error> {
        if let Some(data) = data {
            assert_eq!(data, b"stream");
            *self += 1;
        }
        assert!(!end, "stream remains open during retained datagrams");
        Ok(())
    }
}

pub struct Pull<S = PhantomData<receive::Adaptive>, W = writable::Off> {
    pub connected: u8,
    pub closed: u32,
    pub streams: S,
    pub error: Option<Error>,
    pub terminal: Option<stream::Event>,
    interest: PhantomData<fn() -> W>,
}

impl<S: Default, W> Default for Pull<S, W> {
    fn default() -> Self {
        Self {
            connected: 0,
            closed: 0,
            streams: S::default(),
            error: None,
            terminal: None,
            interest: PhantomData,
        }
    }
}

impl<'d, S: Streams<'d>, W: writable::Interest> protocol::Protocol<'d> for &mut Pull<S, W> {
    type Writable = W;
    type Receive = S::Buffer;
    const DATAGRAMS: handler::Delivery = handler::Delivery::Pull;
    const STREAMS: handler::Delivery = S::MODE;

    fn connect<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        let index = slot.id().index();
        assert!(index < u8::BITS);
        let bit = 1 << index;
        let this = self.get_mut();
        assert_eq!(this.connected & bit, 0, "one connect per source");
        this.connected |= bit;
    }

    fn failed(self: Pin<&mut Self>, attempt: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.get_mut().error.get_or_insert(Error::Attempt {
            attempt: attempt.id(),
            error,
        });
    }

    fn datagram<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>, _: S::Buffer) {
        self.get_mut().error.get_or_insert(Error::PushDatagram);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Id,
        data: Option<S::Buffer>,
        end: bool,
    ) {
        let this = self.get_mut();
        if let Err(error) = this.streams.delivered(data, end) {
            this.error.get_or_insert(error);
        }
    }

    fn stream_event<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        event: stream::Event,
    ) {
        self.get_mut().terminal.get_or_insert(event);
    }

    fn close<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {
        self.get_mut().closed += 1;
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().error.get_or_insert(Error::Receive(error));
    }

    fn notice<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        notice: protocol::Notice<'_, 'd, DOMAIN, Self::Receive>,
    ) {
        if let protocol::Notice::Diagnostic { detail: error, .. } = notice {
            self.get_mut()
                .error
                .get_or_insert_with(|| Error::Diagnostic(error.clone()));
        }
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

    fn notice<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        notice: protocol::Notice<'_, 'd, DOMAIN, Self::Receive>,
    ) {
        if let protocol::Notice::Diagnostic { detail: error, .. } = notice {
            self.get_mut()
                .error
                .get_or_insert_with(|| Error::Diagnostic(error.clone()));
        }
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
pub struct DatagramApp<'events, 'd, 'pool, P: protocol::Protocol<'d> = &'events mut Pull<usize>> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'events mut Server<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: client::Dialer<'pool, 'd, 1, P, Immediate>,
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
    pub client: client::Dialer<'d, 'd, 1, &'events mut Pull, Immediate>,
}
