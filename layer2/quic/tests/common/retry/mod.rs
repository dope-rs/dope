pub mod domains;
pub mod sender;
pub mod socket;
pub mod timing;
pub mod traces;
use dope::core::io::datagram::payload::Len;
use dope_quic::errors::Code;
use dope_quic::runtime::endpoint::config::Config;

use settings::claim::Needs;
use settings::errors::Claim;
use std::cell::Cell;
use std::marker::PhantomPinned;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use crate::common::retry::traces::{CausalConfig, CauseBackoff, Immediate};
use dope::core::driver::schedule::clock;
use dope::core::driver::settings;
use dope::runtime::shutdown;
use dope_quic::client;
use dope_quic::client::AttemptId;
use dope_quic::client::AttemptScope;
use dope_quic::client::Dialer;
use dope_quic::client::SlotId;
use dope_quic::client::auth;
use dope_quic::client::protocol;
use dope_quic::conn::{
    id,
    life::{options, status},
    scope,
    stream::Event,
    wire::ingress::events,
};
use dope_quic::errors::{self, Connect, detail};
use dope_quic::proto::cid;
use dope_quic::runtime::mux::handler::{self, writable::Off};
use dope_quic::runtime::{endpoint::Endpoint, routing};
use dope_quic::stream::release;
use dope_quic::wire::stream::Id;
use dope_test::harness::observe::VecCellExt as _;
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

pub struct Finish {
    pub stop: Option<shutdown::Trigger>,
    pub done: Rc<Cell<Vec<Result<(), Fire>>>>,
}

#[derive(Debug)]
pub enum Fire {
    Missing,
    Trigger(shutdown::FireError),
}

impl Finish {
    pub fn fire(&mut self) {
        self.done.push(
            self.stop
                .take()
                .ok_or(Fire::Missing)
                .and_then(|stop| stop.fire().map_err(Fire::Trigger)),
        );
    }
}

pub struct Close<const READY: bool = true>(pub Rc<Errors>);

impl<'d, const READY: bool> handler::Handler<'d, SERVER_ROUTE, Vec<u8>, id::Driver<'d>>
    for Close<READY>
{
    type Connection = ();
    type Writable = Off;

    const ESTABLISHED: bool = READY;
    const DATAGRAMS: bool = !READY;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, SERVER_ROUTE, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut conn: scope::Access<'scope, 'd, SERVER_ROUTE, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
        _: clock::Moment<'d>,
    ) {
        if READY {
            conn.close(Code::ZERO, Vec::new());
        }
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

    fn packet_error(self: Pin<&mut Self>, from: SocketAddr, error: errors::Receive, len: usize) {
        self.0.packets.push((from, error, len));
    }
}

impl<'d, const READY: bool> release::Sink<id::Handle<id::Driver<'d>, SERVER_ROUTE>>
    for Pin<&mut Close<READY>>
{
    type Mode = evidence::Off;
}

impl<'peer, 'd, const READY: bool>
    events::Sink<id::Handle<id::Driver<'d>, SERVER_ROUTE>, &'peer SocketAddr>
    for Pin<&mut Close<READY>>
{
    const DIAGNOSTICS: bool = true;

    fn certificate(
        &mut self,
        handle: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
        from: &'peer SocketAddr,
        failure: &rustls::Error,
    ) {
        self.0.certificate(handle, *from, failure);
    }

    fn diagnostic(&mut self, from: &'peer SocketAddr, len: usize, detail: &detail::Diagnostic) {
        self.0.detail.set(Some((*from, len, detail.clone())));
    }
}

#[derive(Default)]
pub struct Attempts {
    pub connects: Rc<Cell<usize>>,
    pub connected: bool,
    pub previous: Cell<Option<AttemptId>>,
    pub current: Cell<Option<AttemptId>>,
    pub closing: Cell<Option<AttemptId>>,
    pub exact_checked: Rc<Cell<bool>>,
}

#[pin_project::pin_project]
pub struct Events {
    pub attempts: Attempts,
    pub finish: Finish,
    pub timed_out: Rc<Cell<bool>>,
    pub address: Rc<Cell<*const Events>>,
    pub streams: Rc<Cell<Option<(AttemptId, Id, usize)>>>,
    pub errors: Rc<Errors>,
    #[pin]
    pub pinned: PhantomPinned,
}

impl Events {
    pub fn new(stop: shutdown::Trigger) -> Self {
        Self {
            attempts: Attempts::default(),
            finish: Finish {
                stop: Some(stop),
                done: Rc::default(),
            },
            timed_out: Rc::default(),
            address: Rc::default(),
            streams: Rc::default(),
            errors: Rc::default(),
            pinned: PhantomPinned,
        }
    }

    pub fn settings(entries: u32, res: impl settings::Resource) -> Result<settings::Config, Claim> {
        let baseline = Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(entries)?,
            Len::fixed::<2048>(),
        ));
        Needs::from_tree(&res)?.apply_to(baseline)
    }

    pub fn observe(self: Pin<&Self>) {
        let address = self.get_ref() as *const Self;
        let prior = self.address.get();
        if prior.is_null() {
            self.address.set(address);
        } else if prior != address {
            self.errors
                .violations
                .push(Violation::Moved(prior, address));
        }
    }

    pub fn stop_timeout(self: Pin<&mut Self>) {
        self.as_ref().observe();
        let events = self.project();
        events.timed_out.set(true);
        events.finish.fire();
    }

    fn slot(&self, callback: Call, slot: &client::SlotScope<'_>, expected: usize) {
        if slot.id() != SlotId::from_index(0) || slot.generation() != expected as u32 {
            self.errors.violations.push(Violation::Slot {
                callback,
                timed_out: self.timed_out.get(),
                id: slot.id(),
                generation: slot.generation(),
                expected,
            });
        }
    }
}

impl<'d> protocol::Protocol<'d> for Events {
    type Writable = Off;
    type Receive = Vec<u8>;

    fn failed(self: Pin<&mut Self>, attempt: AttemptScope<'_, 'd>, error: Connect) {
        self.as_ref().observe();
        self.errors.connections.push(format!(
            "connect attempt {} failed: {error:?}",
            attempt.id().generation(),
        ));
    }

    fn packet_error(self: Pin<&mut Self>, from: SocketAddr, error: errors::Receive, len: usize) {
        self.as_ref().observe();
        self.errors.packets.push((from, error, len));
    }

    fn diagnostic(self: Pin<&mut Self>, from: SocketAddr, detail: &detail::Diagnostic, len: usize) {
        self.as_ref().observe();
        self.errors.detail.set(Some((from, len, detail.clone())));
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        from: SocketAddr,
        failure: &rustls::Error,
    ) {
        self.as_ref().observe();
        self.errors.certificate(handle, from, failure);
    }

    fn connect<'scope>(mut self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        self.as_ref().observe();
        let connects = self.attempts.connects.get() + 1;
        self.slot(Call::Connect, &slot, connects);
        if slot.attempt_id().generation() != slot.generation() {
            self.errors.violations.push(Violation::Generation {
                attempt: slot.attempt_id().generation(),
                slot: slot.generation(),
            });
        }
        let this = self.as_mut().project();
        this.attempts
            .previous
            .set(this.attempts.current.replace(Some(slot.attempt_id())));
        this.attempts.connects.set(connects);
        this.attempts.connected = true;
        if connects == 3 {
            this.finish.fire();
        }
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        data: Self::Receive,
    ) {
        self.as_ref().observe();
        self.slot(Call::Datagram, &slot, self.attempts.connects.get());
        if data.as_slice() != [0x42] {
            self.errors.violations.push(Violation::Datagram(data));
        }
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        id: Id,
        data: Option<Self::Receive>,
        _: bool,
    ) {
        self.as_ref().observe();
        self.streams.set(Some((
            slot.attempt_id(),
            id,
            data.map_or(0, |data| data.len()),
        )));
    }

    fn close<'scope>(mut self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        self.as_ref().observe();
        self.slot(Call::Close, &slot, self.attempts.connects.get());
        assert_eq!(self.attempts.closing.take(), Some(slot.attempt_id()));
        self.as_mut().project().attempts.connected = false;
    }

    fn closing<'scope, const DOMAIN: u8>(
        self: Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        state: status::View<'scope, 'd, DOMAIN, Vec<u8>>,
    ) {
        if self.attempts.connected {
            assert!(state.peer_certificates().is_some());
            assert_eq!(self.attempts.closing.replace(Some(slot.attempt_id())), None);
        }
    }

    fn stream_event<'scope>(
        self: Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        event: Event,
    ) {
        self.as_ref().observe();
        let (kind, id, code) = match event {
            Event::Reset {
                id,
                error_code: code,
            } => ("reset", id, code),
            Event::Stopped {
                id,
                error_code: code,
            } => ("stopped", id, code),
            Event::Writable | Event::Readable { .. } => return,
        };
        self.errors.connections.push(format!(
            "unexpected {kind} for {:?}, stream {id:?}: {code:?}",
            slot.attempt_id(),
        ));
    }
}

impl<'d> client::raw::Control<'d> for Events {
    type View<'step>
        = Pin<&'step mut Self>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(protocol: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        protocol
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Causal<'d, 'state> {
    #[pin]
    #[app]
    pub server: Endpoint<'d, SERVER_ROUTE, Close>,
    #[pin]
    #[app(control)]
    pub client: Dialer<
        'd,
        'd,
        CLIENT_ROUTE,
        Events,
        CauseBackoff<'state>,
        auth::Owned,
        CausalConfig<'state>,
    >,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Pooled<'d, 'tls> {
    #[pin]
    #[app]
    pub server: Endpoint<'d, SERVER_ROUTE, Close<false>>,
    #[pin]
    #[app(control)]
    pub client: Dialer<'d, 'd, CLIENT_ROUTE, Events, Immediate, auth::Pooled<'tls>>,
}

#[derive(Default)]
pub struct Errors {
    pub packets: Cell<Vec<(SocketAddr, errors::Receive, usize)>>,
    pub certificates: Cell<Vec<String>>,
    pub connections: Cell<Vec<String>>,
    pub detail: Cell<Option<(SocketAddr, usize, detail::Diagnostic)>>,
    pub violations: Cell<Vec<Violation>>,
}

#[derive(Debug)]
pub enum Call {
    Connect,
    Datagram,
    Close,
}

#[derive(Debug)]
pub enum Violation {
    Moved(*const Events, *const Events),
    Slot {
        callback: Call,
        timed_out: bool,
        id: SlotId,
        generation: u32,
        expected: usize,
    },
    Generation {
        attempt: u32,
        slot: u32,
    },
    Datagram(Vec<u8>),
    MissingCurrent,
    Current(errors::Access),
    Previous(Result<(), errors::Access>),
    Path(Option<(Option<Duration>, u64)>),
}

impl Errors {
    fn certificate<'d, const DOMAIN: u8>(
        &self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        from: SocketAddr,
        failure: &rustls::Error,
    ) {
        self.certificates.push(format!(
            "certificate route: {DOMAIN}, connection: {}, generation: {}, from: {from:?}, failure: {failure:?}",
            handle.index(), handle.generation(),
        ));
    }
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
