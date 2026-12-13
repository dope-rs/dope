use dope_quic::runtime::mux::{Disposition, handler::Change};
pub mod domains;
pub mod failure;
pub mod sender;
pub mod timing;
pub mod traces;
use dope::core::io::datagram::payload::Len;
use dope_quic::errors::Code;
use dope_quic::runtime::endpoint::config::Config;

use settings::claim::Needs;
use settings::errors::Claim;
use std::cell::Cell;
use std::io;
use std::marker::PhantomPinned;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::pin::Pin;
use std::ptr;
use std::time::Duration;

use crate::common::{peer, retry::traces::Immediate, runtime::Error, suite::peers::tls};
use dope::core::driver::schedule::clock;
use dope::core::driver::settings;
use dope::runtime::shutdown;
use dope_quic::client;
use dope_quic::client::AttemptId;
use dope_quic::client::AttemptScope;
use dope_quic::client::Dialer;
use dope_quic::client::SlotId;
use dope_quic::client::protocol;
use dope_quic::conn::{
    id,
    life::{options, tls::clients},
    scope,
    stream::Event,
    wire::ingress::events,
};
use dope_quic::errors::{self, Connect};
use dope_quic::proto::{cid, param};
use dope_quic::runtime::mux::handler::{self, writable::Off};
use dope_quic::runtime::{
    endpoint::{client::Plan, server},
    receive, routing,
};
use dope_quic::stream::release;
use dope_quic::wire::{frame, stream::Id};
use o3::buffer::hold::evidence;

pub const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 64,
    outgoing_bytes_capacity: 1 << 20,
    packet_buffer_slots: 64,
    packet_buffer_bytes: u16::MAX as u32,
    cid_rotation: cid::Rotation::disabled(),
    opening_lifetime: None,
};
pub const SERVER_ROUTE: u8 = 0;
pub const CLIENT_ROUTE: u8 = 1;
pub const BIND: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

pub(crate) fn initial(
    dcid: &[u8],
    scid: &[u8],
    number: u64,
    token: &[u8],
) -> Result<Vec<u8>, peer::Wire> {
    peer::Initial::new(dcid, scid, number)
        .token(token)
        .seal(&[frame::TYPE_PING])
}

#[derive(Debug)]
pub enum InitialError {
    Packet(peer::Wire),
    Socket(io::Error),
}

pub(crate) fn send_initial(
    socket: &UdpSocket,
    server: SocketAddr,
    dcid: &[u8],
    scid: &[u8],
    number: u64,
    token: &[u8],
) -> Result<usize, InitialError> {
    let packet = initial(dcid, scid, number, token).map_err(InitialError::Packet)?;
    socket
        .send_to(&packet, server)
        .map_err(InitialError::Socket)
}

pub(crate) const fn budget(n: usize) -> client::Config {
    client::Config {
        event_budget: n,
        retry_budget: n,
    }
}

pub(crate) fn endpoints<'g>() -> Result<
    (
        server::Plan<'g, SERVER_ROUTE, receive::Copied>,
        Plan<CLIENT_ROUTE>,
        clients::Authority,
        options::Options,
    ),
    Error,
> {
    let (identity, pin) = peer::raw(0x39).map_err(Error::Identity)?;
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .try_build()
        .map_err(Error::Parameters)?;
    let source = identity.server().map_err(Error::Tls)?;
    let auth = tls::client(pin).map_err(Error::Tls)?;
    let serve =
        server::Plan::from_params(BIND, source, params.clone(), ENDPOINT).map_err(Error::Plan)?;
    let dial = Plan::new(BIND, ENDPOINT).map_err(Error::Config)?;
    let options = options::Options::try_from(params).map_err(Error::Options)?;
    Ok((serve, dial, auth, options))
}

#[derive(Default)]
pub struct Observed {
    pub connects: Cell<u32>,
    pub stops: Cell<u32>,
    pub failure: Cell<Option<shutdown::FireError>>,
    pub address: Cell<*const ()>,
    pub stream: Cell<Option<Id>>,
    pub packet: Cell<Option<errors::Receive>>,
    pub cert: Cell<Option<rustls::Error>>,
}

pub struct Close<'a, const READY: bool = true>(pub &'a Observed);

impl<'d, const READY: bool> handler::Handler<'d, SERVER_ROUTE, Vec<u8>, id::Driver<'d>>
    for Close<'_, READY>
{
    type Connection = ();
    type Writable = Off;

    const ESTABLISHED: bool = READY;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, SERVER_ROUTE, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut conn: scope::Access<'scope, 'd, SERVER_ROUTE, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if READY && matches!(change, Change::Established(_)) {
            conn.close(Code::ZERO, Vec::new());
        }
        Disposition::Accept
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut conn: scope::Access<'scope, 'd, SERVER_ROUTE, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
        data: Vec<u8>,
        _: clock::Moment<'d>,
    ) {
        if !READY {
            assert_eq!(data, [0x42], "client-ready datagram");
            conn.close(Code::ZERO, Vec::new());
        }
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.0.packet.set(Some(error));
    }
}

impl<'d, const READY: bool> release::Sink<id::Handle<id::Driver<'d>, SERVER_ROUTE>>
    for Pin<&mut Close<'_, READY>>
{
    type Mode = evidence::Off;
}

impl<I, P, const READY: bool> events::Certificate<I, P> for Pin<&mut Close<'_, READY>> {
    fn certificate(&mut self, _: I, _: P, failure: &rustls::Error) {
        self.0.cert.set(Some(failure.clone()));
    }
}

#[pin_project::pin_project]
pub struct Events<'a> {
    observed: &'a Observed,
    stop: Cell<Option<shutdown::Trigger>>,
    pub current: Option<AttemptId>,
    pub previous: Option<AttemptId>,
    pub connected: bool,
    closing: Option<AttemptId>,
    #[pin]
    pinned: PhantomPinned,
}

impl<'a> Events<'a> {
    pub const CONNECTIONS: u32 = 3;

    pub fn new(observed: &'a Observed, stop: shutdown::Trigger) -> Self {
        Self {
            observed,
            stop: Cell::new(Some(stop)),
            current: None,
            previous: None,
            connected: false,
            closing: None,
            pinned: PhantomPinned,
        }
    }

    pub fn settings(entries: u32, res: impl settings::Resource) -> Result<settings::Config, Claim> {
        Self::layout::<false>(entries, Len::fixed::<2048>(), res)
    }

    pub fn layout<const EXACT: bool>(
        entries: u32,
        len: Len,
        res: impl settings::Resource,
    ) -> Result<settings::Config, Claim> {
        let base = Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(entries)?,
            len,
        ));
        let needs = Needs::from_tree(&res)?;
        if EXACT {
            needs.apply_exact(base)
        } else {
            needs.apply_to(base)
        }
    }

    pub fn observe(&self) {
        let address = ptr::from_ref(self).cast::<()>();
        let previous = self.observed.address.replace(address);
        assert!(previous.is_null() || previous == address);
    }

    pub fn stop(&self) {
        self.observe();
        self.observed.stops.set(self.observed.stops.get() + 1);
        if let Some(stop) = self.stop.take() {
            self.observed.failure.set(stop.fire().err());
        }
    }

    fn check_slot(&self, slot: &client::SlotScope<'_>) {
        assert_eq!(slot.id(), SlotId::from_index(0));
        assert_eq!(slot.generation(), self.observed.connects.get());
    }
}

impl<'d> protocol::Protocol<'d> for Events<'_> {
    type Writable = Off;
    const CLOSING: bool = true;
    type Receive = Vec<u8>;

    fn failed(self: Pin<&mut Self>, _: AttemptScope<'_, 'd>, _: Connect) {
        self.as_ref().observe();
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.as_ref().observe();
        self.observed.packet.set(Some(error));
    }

    fn notice<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        notice: protocol::Notice<'_, 'd, DOMAIN, Self::Receive>,
    ) {
        match notice {
            protocol::Notice::Closing(slot, state) => {
                if self.connected {
                    self.check_slot(&slot);
                    assert!(state.tls().certs().is_some());
                }
                assert_eq!(self.project().closing.replace(slot.attempt_id()), None);
            }
            protocol::Notice::Diagnostic { .. } => self.as_ref().observe(),
            _ => {}
        }
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        failure: &rustls::Error,
    ) {
        self.as_ref().observe();
        self.observed.cert.set(Some(failure.clone()));
    }

    fn connect<'scope>(mut self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        self.as_ref().observe();
        let count = self.observed.connects.get() + 1;
        self.observed.connects.set(count);
        self.check_slot(&slot);
        assert_eq!(slot.attempt_id().generation(), slot.generation());
        let this = self.as_mut().project();
        *this.previous = this.current.replace(slot.attempt_id());
        *this.connected = true;
        if count == Self::CONNECTIONS {
            self.stop();
        }
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        data: Vec<u8>,
    ) {
        self.as_ref().observe();
        self.check_slot(&slot);
        assert_eq!(data, [0x42]);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        id: Id,
        _: Option<Vec<u8>>,
        _: bool,
    ) {
        self.as_ref().observe();
        self.observed.stream.set(Some(id));
    }

    fn close<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        self.as_ref().observe();
        let this = self.project();
        assert_eq!(this.closing.take(), Some(slot.attempt_id()));
        *this.connected = false;
    }

    fn stream_event<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>, _: Event) {
        self.as_ref().observe();
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Causal<'d, 'state> {
    #[pin]
    #[app]
    pub server: crate::Host<'d, SERVER_ROUTE, Close<'state>>,
    #[pin]
    #[app(control)]
    pub client: Dialer<
        'd,
        'd,
        CLIENT_ROUTE,
        Events<'state>,
        traces::Backoff<'state>,
        clients::Authority,
        traces::Config<'state>,
    >,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Pooled<'d, 'tls> {
    #[pin]
    #[app]
    pub server: crate::Host<'d, SERVER_ROUTE, Close<'tls, false>>,
    #[pin]
    #[app(control)]
    pub client: Dialer<'d, 'd, CLIENT_ROUTE, Events<'tls>, Immediate, &'tls clients::Pool>,
}

pub struct Routed {
    pub route: routing::Shard,
    pub options: options::Options,
}

impl client::ConfigSource for Routed {
    fn config<'scope, 'd>(
        &'scope mut self,
        attempt: client::AttemptScope<'scope, 'd>,
    ) -> Option<options::Options> {
        if attempt.id().slot().index() == u32::from(self.route.index()) {
            client::ConfigSource::config(&mut self.options, attempt)
        } else {
            None
        }
    }
}

pub struct Zero;

impl client::Backoff for Zero {
    fn retry_after<'scope>(&'scope self, _: client::RetryScope<'scope>) -> Duration {
        Duration::ZERO
    }
}
