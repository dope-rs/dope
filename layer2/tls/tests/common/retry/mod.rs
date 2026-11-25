use std::{
    cell::{Cell, RefCell}, convert::Infallible, mem::MaybeUninit,
    num::NonZero, ops::ControlFlow, pin::Pin, sync::Arc, task::Poll, time::Duration,
};

use dope::core::{
    driver::{
        self, retained::flight, route::{self, Epoch, KeyTag, kind},
        route::indices::SlotIndex, schedule::{self, ready}, settings::{self, claim::Needs},
        storage as driver_storage,
    },
    io::{self, event as io_event, fd::handles::Descriptor, socket, socket::install::Install},
    random::Seed,
};
use dope::manifold::{
    app::{Host, dispatch::{self, event}, env::Bundle, receive::{self, limits}},
    network::{
        connection::egress,
        listener::{self, conn, config::Config, handler::{self, failures, retire, send}, topology::Layout},
        wire::{domain::Owner, open, receive::scoped, terminal},
    },
    timing,
};
use dope::net::tcp::Tcp;
use dope::runtime::{executor::{self, drive, session}, random};
use dope_test::{
    fibers::{self, TEST},
    harness::{GUARD, peer, signals::{Gate, Progress}},
    scope::{Driver, Run},
};
use dope_tls::tls::{Tls, endpoint, endpoint::layout::Staged, roles::Server};
use o3::{
    buffer::{Residency as _, hold, resident, storage, write::SpareExt as _},
    mem::slot,
};
use crate::common::{fiber::Peer, native, state};

type Route = KeyTag<0>;
type Wire = Tls<Server>;
type Body<'d> = resident::Shared<'d>;
type Bound = resident::bound::Unbounded;
type Mode = egress::exec::Fallible;
type Ctx<'a, 'w, 'd> = conn::Ctx<'a, 'w, 'd, Route, Wire, Body<'d>, u8, Mode>;
const PARTIAL_BYTES: usize = 128 * 1024;
const FIRST: &[u8] = &[b's'; 512];
const SIBLING: &[u8] = b"provided";
const AFTER: &[u8] = b"after";
const UPDATES: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Case { Partial, Updates, Failed, Released, Close, Full, Scoped }

struct Seen<'d> {
    case: Case,
    errors: RefCell<Vec<native::Error>>,
    ids: Cell<[Option<conn::Id<'d, Route>>; 2]>,
    targets: Cell<[Option<ready::Target<'d>>; 2]>,
    connected: Gate,
    input: [Gate; 2],
    input_bytes: Cell<[usize; 2]>,
    sent: [Gate; 2],
    sent_bytes: Cell<[usize; 2]>,
    applied: [Gate; 2],
    native_input: [Gate; 2],
    native_bytes: Cell<[usize; 2]>,
    native_address: Cell<*const u8>,
    hold: Cell<Option<u32>>,
    held: Gate,
    release: Cell<bool>,
    armed: Cell<[bool; 2]>,
    activated: [Gate; 2],
    deferred: Gate,
    returned: [Gate; 2],
    closed: [Gate; 2],
    failures: Gate,
    addresses: Cell<[*const u8; 2]>,
    pressure: Cell<Option<route::Target<'d, Route>>>,
    pressured: Cell<u32>,
    drained: Gate,
    blocked: Cell<bool>,
    retained: RefCell<Option<storage::Shared>>,
    previous: RefCell<Option<Body<'d>>>,
    sibling: Cell<*const u8>,
    staged: Gate,
    replayed: Gate,
}
impl<'d> Seen<'d> {
    fn new(case: Case) -> Self {
        Self {
            case, errors: RefCell::new(Vec::new()),
            ids: Cell::new([None; 2]), targets: Cell::new([None; 2]),
            connected: Gate::new(), input: std::array::from_fn(|_| Gate::new()),
            input_bytes: Cell::new([0; 2]), sent: std::array::from_fn(|_| Gate::new()),
            sent_bytes: Cell::new([0; 2]), applied: std::array::from_fn(|_| Gate::new()),
            native_input: std::array::from_fn(|_| Gate::new()), native_bytes: Cell::new([0; 2]),
            native_address: Cell::new(std::ptr::null()),
            hold: Cell::new(matches!(case, Case::Updates).then_some(1)),
            held: Gate::new(), release: Cell::new(false), armed: Cell::new([false; 2]),
            activated: std::array::from_fn(|_| Gate::new()), deferred: Gate::new(),
            returned: std::array::from_fn(|_| Gate::new()), closed: std::array::from_fn(|_| Gate::new()),
            failures: Gate::new(), addresses: Cell::new([std::ptr::null(); 2]),
            pressure: Cell::new(None), pressured: Cell::new(0), drained: Gate::new(),
            blocked: Cell::new(false), retained: RefCell::new(None), previous: RefCell::new(None), sibling: Cell::new(std::ptr::null()),
            staged: Gate::new(), replayed: Gate::new(),
        }
    }
    fn arm(&self, index: usize) {
        let mut armed = self.armed.get();
        armed[index] = true;
        self.armed.set(armed);
        self.targets.get()[index].expect("admitted connection").wake();
    }
}

impl Progress for Seen<'_> {
    fn hits(&self) -> u32 {
        self.connected.hits().saturating_add(self.errors.borrow().len() as u32)
    }
}

struct App<'a, 'd> {
    seen: &'a Seen<'d>,
    budget: &'a resident::Budget<'d>,
    bodies: [Option<Body<'d>>; 2],
    pressure: Option<(Descriptor<'d>, flight::Slots<'d, Route>, route::Target<'d, Route>)>,
}
impl<'d> handler::Application<'d, Route> for App<'_, 'd> {
    type Conn = bool;
    type Build = Infallible;
    type Wire = Wire;
    type WireFailure = Self;
    type Retirement = retire::Close;
    type Egress = Body<'d>;
    type EgressTag = u8;
    type EgressMode = Mode;
    type Input = receive::Scoped<true>;
    type Send = send::Silent;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<bool, Infallible> { Ok(false) }
    fn seal(self: Pin<&mut Self>) -> Pin<&mut Self> {
        self.seen.armed.set([false; 2]);
        self
    }
    fn build_failed(self: Pin<&mut Self>, never: Infallible) { match never {} }
    fn accept(self: Pin<&mut Self>, _: &mut bool, conn: Ctx<'_, '_, 'd>) -> receive::Outcome {
        let seen = self.seen;
        let index = conn.id().index().into_usize();
        let mut ids = seen.ids.get();
        ids[index] = Some(conn.id());
        seen.ids.set(ids);
        let mut targets = seen.targets.get();
        targets[index] = Some(conn.wake_target());
        seen.targets.set(targets);
        seen.connected.hit();
        receive::Outcome::Continue
    }
    fn is_blocked(self: Pin<&Self>, _: &bool, _: conn::Ref<'_, '_, 'd, Route, Wire>) -> bool {
        self.seen.blocked.get()
    }
    fn can_receive(self: Pin<&Self>, _: &bool, _: conn::Ref<'_, '_, 'd, Route, Wire>) -> bool {
        true
    }
    fn activate(
        self: Pin<&mut Self>, used: &mut bool, mut conn: Ctx<'_, '_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let this = self.get_mut();
        let index = conn.id().index().into_usize();
        let mut armed = this.seen.armed.get();
        if !armed[index] || *used { return; }
        armed[index] = false;
        this.seen.armed.set(armed);
        if index == 1 && matches!(this.seen.case, Case::Close | Case::Full) {
            if let Some((socket, flights, target)) = &this.pressure {
                let mut admitted = 0;
                for _ in 0..513 {
                    match flights.shutdown(driver.reborrow(), socket, *target) {
                        Ok(flight) => { drop(flight); admitted += 1; }
                        Err(error) => {
                            assert_eq!(error.cause(), driver::result::SubmitCause::Full);
                            break;
                        }
                    }
                }
                assert!(admitted < 513);
                this.seen.pressured.set(admitted);
            }
            assert_eq!(conn.negotiated_protocol(), Poll::Ready(None));
            conn.shutdown();
            *used = this.seen.case != Case::Close || this.seen.activated[index].hits() != 0;
            this.seen.activated[index].hit();
            return;
        }
        let body = this.bodies[index].take().expect("one original response");
        let body = conn::write::body::prepare::<_, Bound>(body).ok().expect("admitted body geometry");
        let mut space = MaybeUninit::uninit();
        let value = slot::Vacant::new(&mut space).insert((body, if index == 0 { 17 } else { 23 }));
        match conn.admit(value, driver) {
            Ok(()) => {
                *used = true;
                this.seen.activated[index].hit();
                if this.seen.case != Case::Partial { conn.close_after(); }
            }
            Err(rejected) => {
                let (value, error) = rejected.into_parts();
                let (body, tag) = value.into_inner();
                assert_eq!(tag, if index == 0 { 17 } else { 23 });
                assert_eq!(body.as_inner().as_ptr(), this.seen.addresses.get()[index]);
                this.bodies[index] = Some(body.into_inner());
                assert!(matches!(error, conn::write::body::Error::Deferred(conn::write::Deferred::Capacity)));
                this.seen.deferred.hit();
            }
        }
    }
    fn released(
        self: Pin<&mut Self>, id: conn::Id<'d, Route>, body: slot::Occupied<'_, Body<'d>>,
        tag: u8, disposition: handler::Disposition,
    ) {
        let index = id.index().into_usize();
        assert_eq!(tag, if index == 0 { 17 } else { 23 });
        assert_eq!(body.as_ptr(), self.seen.addresses.get()[index]);
        assert_eq!(self.seen.returned[index].hits(), 0);
        if self.seen.case == Case::Partial && index == 0 {
            assert_eq!(body.len(), PARTIAL_BYTES);
            assert!(body.iter().all(|byte| *byte == b'x'));
            assert_eq!(body.resident(), PARTIAL_BYTES);
            assert_eq!(self.budget.resident(), PARTIAL_BYTES);
            assert!(matches!(disposition, handler::Disposition::Closed));
        } else {
            assert!(matches!(disposition, handler::Disposition::Sent));
        }
        self.seen.returned[index].hit();
    }
    fn close(self: Pin<&mut Self>, _: &mut bool, id: conn::Id<'d, Route>) {
        self.seen.closed[id.index().into_usize()].hit();
    }
}
impl<'a, 'w, 'd: 'w> failures::Policy<'w, 'd, App<'a, 'd>, Route> for App<'a, 'd> {
    fn open_failed(app: Pin<&mut App<'a, 'd>>, error: open::Error<'w, Wire>) {
        app.seen.errors.borrow_mut().push(native::Error::Config(error.into_cause()));
    }
    fn peer(app: Pin<&mut App<'a, 'd>>, error: socket::Error) {
        app.seen.errors.borrow_mut().push(native::Error::Socket(error));
    }
    fn wire_failed(
        app: Pin<&mut App<'a, 'd>>, _: &mut bool, conn: Ctx<'_, 'w, 'd>,
        error: terminal::Error<'w, Wire>,
    ) {
        assert!(app.seen.case == Case::Failed && conn.id().index().into_usize() == 0);
        assert_eq!(conn.negotiated_protocol(), Poll::Ready(None));
        assert!(matches!(error.into_parts(), (dope_tls::Error::Tls(rustls::Error::DecryptError), None)));
        app.seen.failures.hit();
    }
}
impl<'w, 'd: 'w> handler::Scoped<'w, 'd, Route> for App<'_, 'd> {
    fn retention(&self) -> limits::Budget {
        limits::Budget::new(hold::limits::Bound::new(4096), 0)
    }
    fn scoped_chunk<'s>(
        self: Pin<&mut Self>, _: &mut bool, conn: Ctx<'_, 'w, 'd>,
        mut input: scoped::Input<'s, 'w, 'd, Wire>, _: &mut driver::Context<'_, 'd>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>> {
        let seen = self.seen;
        let index = conn.id().index().into_usize();
        assert_eq!(conn.negotiated_protocol(), Poll::Ready(None));
        while let Some(head) = input.head() {
            let bytes = head.input();
            let bytes = bytes.as_slice();
            if seen.case == Case::Scoped && bytes == FIRST {
                assert_ne!(bytes.as_ptr(), seen.native_address.get());
                let saved: resident::Shared<'d> = head.input().defer_all().bind(hold::Policy::share())
                    .try_into().expect("retain exact staging range");
                assert_eq!(saved.as_slice().as_ptr(), bytes.as_ptr());
                *seen.retained.borrow_mut() = Some(saved.try_owned().expect("independent staging owner"));
                seen.staged.hit();
                input = head.finish().expect("advance staged head");
                continue;
            }
            if seen.case == Case::Scoped && bytes == b"second tail"
                && bytes.as_ptr() == seen.native_address.get()
            {
                let saved: Body<'d> = head.input().defer_all().bind(hold::Policy::share())
                    .try_into().expect("retain preceding provided owner");
                assert_eq!(saved.as_slice().as_ptr(), bytes.as_ptr());
                *seen.previous.borrow_mut() = Some(saved);
            }
            if seen.case == Case::Scoped && bytes == SIBLING {
                if seen.sibling.get().is_null() {
                    seen.sibling.set(bytes.as_ptr());
                    seen.blocked.set(true);
                    seen.input[index].hit();
                    return Err(head.defer());
                }
                assert_eq!(bytes.as_ptr(), seen.sibling.get());
                seen.replayed.hit();
            } else {
                if seen.case == Case::Scoped {
                    assert!(bytes == AFTER || bytes == b"second tail" || bytes == b"B");
                } else {
                    assert!(bytes.iter().all(|byte| *byte == b'A' + index as u8));
                }
                let mut counts = seen.input_bytes.get();
                counts[index] += bytes.len();
                seen.input_bytes.set(counts);
                seen.input[index].hit();
            }
            input = head.finish().expect("consume one admitted head");
        }
        Ok(receive::Outcome::Continue)
    }
}

#[pin_project::pin_project]
struct Observed<'a, 'd, M> {
    #[pin] listener: M,
    seen: &'a Seen<'d>,
    pending: Option<io::Event<'d>>,
}
impl<'d, M> dispatch::raw::Projection<'d> for Observed<'_, 'd, M> {
    type Inner = M;
    fn inner(self: Pin<&Self>) -> Pin<&M> { self.project_ref().listener }
    fn inner_mut(self: Pin<&mut Self>) -> Pin<&mut M> { self.project().listener }
}
impl<'d, M: event::Turn<'d, Access = dispatch::raw::Retained>> Observed<'_, 'd, M> {
    fn replay(
        self: Pin<&mut Self>, turn: schedule::Turn<'_, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, dispatch::raw::Retained>,
    ) {
        let this = self.project();
        if let Some(done) = this.pending.take() {
            let mut space = MaybeUninit::uninit();
            let done = executor::raw::Dispatch::new(slot::Vacant::new(&mut space).insert(done));
            assert!(M::dispatch(this.listener, done, turn, driver.reborrow()).is_continue());
            this.seen.applied[0].hit();
        }
    }
}
// SAFETY: the installed listener remains pinned; only an owned completion is
// delayed. Shutdown returns it to that same listener before native retirement.
// Pressure operations use the disjoint MAX slot on this same route; App owns
// that descriptor and its flight group until this installed owner is retired.
unsafe impl<'d, M> dispatch::raw::Manifold<'d> for Observed<'_, 'd, M>
where M: dispatch::raw::Manifold<'d, Route = Route, PrePark = dispatch::raw::Retained,
        Shutdown = dispatch::raw::Retained> + event::Turn<'d, Access = dispatch::raw::Retained>,
{
    type Route = Route;
    type Dispatch = event::Timed<dispatch::raw::Retained>;
    type Install = dispatch::raw::Projected<Self>;
    type Finish = dispatch::raw::Projected<Self>;
    type Activate = dispatch::raw::Projected<Self>;
    type PrePark = dispatch::raw::Retained;
    type Shutdown = dispatch::raw::Retained;
    const COORDS: usize = M::COORDS;
    unsafe fn pre_park<'b, 'turn>(
        mut self: Pin<&'b mut Self>, turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> Pin<&'b mut Self> {
        if self.seen.release.get() { self.as_mut().replay(turn.reborrow(), driver); }
        unsafe { M::pre_park(self.as_mut().project().listener, turn, driver); }
        self
    }
    fn shutdown<'b, 'turn>(
        mut self: Pin<&'b mut Self>, turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> Pin<&'b mut Self> {
        self.as_mut().replay(turn.reborrow(), driver);
        M::shutdown(self.as_mut().project().listener, turn, driver);
        self
    }
    fn progress<const STOP: bool>(
        self: Pin<&Self>, view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if self.pending.is_some() && self.seen.release.get() { return ControlFlow::Break(()); }
        M::progress::<STOP>(self.project_ref().listener, view, state)
    }
}
impl<'d, M: event::Turn<'d, Access = dispatch::raw::Retained>> event::Turn<'d> for Observed<'_, 'd, M> {
    type Access = dispatch::raw::Retained;
    fn dispatch<'event>(
        owner: Pin<&mut Self>, done: executor::raw::Dispatch<'event, 'd, impl route::Selection>,
        turn: schedule::Turn<'_, 'd>, driver: dispatch::raw::Context<'_, 'd, Self::Access>,
    ) -> ControlFlow<executor::raw::Occupied<'event, 'd>> {
        let this = owner.project();
        let mut sent = None;
        match done.as_ref() {
            io_event::Kind::Send(item) => {
                if this.seen.pressure.get().is_some_and(|target|
                    target.operation::<kind::Send>().matches(item.token().erase_route()))
                {
                    this.seen.drained.hit();
                    drop(done.into_event());
                    return ControlFlow::Continue(());
                }
                let index = this.seen.ids.get().into_iter().position(|id| id.is_some_and(|id|
                    id.target().operation::<kind::Send>().matches(item.token().erase_route())))
                    .expect("native SEND belongs to a live fixture connection");
                if let Ok(bytes) = item.outcome() {
                    let mut counts = this.seen.sent_bytes.get();
                    counts[index] += bytes.into_raw();
                    this.seen.sent_bytes.set(counts);
                }
                this.seen.sent[index].hit();
                if index == 0 && this.seen.hold.get() == Some(this.seen.sent[index].hits()) {
                    assert!(this.pending.is_none());
                    *this.pending = Some(done.into_event().into_inner());
                    this.seen.hold.set(None);
                    this.seen.held.hit();
                    return ControlFlow::Continue(());
                }
                sent = Some(index);
            }
            io_event::Kind::Recv(item) => {
                if let io_event::net::recv::Outcome::Data(bytes) = item.value() {
                    let index = this.seen.ids.get().into_iter().position(|id| id.is_some_and(|id|
                        id.target().operation::<kind::Recv>().matches(item.token().erase_route())))
                        .expect("native RX belongs to a live fixture connection");
                    let mut counts = this.seen.native_bytes.get();
                    counts[index] += bytes.as_slice().len();
                    this.seen.native_bytes.set(counts);
                    this.seen.native_address.set(bytes.as_slice().as_ptr());
                    this.seen.native_input[index].hit();
                }
            }
            _ => {}
        }
        let result = M::dispatch(this.listener, done, turn, driver);
        if result.is_continue() && let Some(index) = sent { this.seen.applied[index].hit(); }
        result
    }
}

pub fn run(case: Case) -> Result<(), Vec<native::Error>> {
    let key = state::signing_key().expect("server identity");
    let pubkey = key.public_key();
    let net = Config::<Tcp> {
        max_connections: 2, per_ip: None, direct_flights: 0.into(),
        bind: ([127, 0, 0, 1], 0).into(), backlog: socket::Backlog::fixed::<2>(),
        stream: Default::default(), transport: Default::default(),
        egress: if case == Case::Partial {
            dope::net::link::egress::Config::shared(
                dope::net::link::egress::Credit::fixed::<1, { PARTIAL_BYTES as u32 }>())
        } else {
            dope::net::link::egress::Config::shared(
                dope::net::link::egress::Credit::fixed::<4, { PARTIAL_BYTES as u32 }>())
        },
    }.try_prepare().expect("listener capacity");
    let layout = Layout::<Route, receive::Scoped<true>>::new(net.connections());
    let config = Needs::from_tree(&layout).and_then(|needs| needs.resolve::<timing::Throughput>())
        .expect("driver capacity");
    let mut outcome = Ok(());
    Driver::new(config.with_queues(state::QUEUES)
        .with_receive(settings::Receive::fixed::<8, 4096>())
        .with_domains(settings::Domain::fixed::<2>()))
    .run((), Run::new(|_, mut session| {
        let seen = Seen::new(case);
        let budget = session.driver().storage.budget(driver_storage::Resident::bytes(PARTIAL_BYTES))
            .expect("one response owner");
        let first = if case == Case::Partial {
            let charge = budget.try_charge(PARTIAL_BYTES).expect("response charge");
            let mut body = storage::Owned::try_from_charge(charge).expect("response storage");
            let mut spare = body.spare(); spare.fill(b'x'); spare.commit(); body.freeze()
        } else { Body::from(b"first reply".as_slice()) };
        let second = Body::from(b"second reply".as_slice());
        seen.addresses.set([first.as_ptr(), second.as_ptr()]);
        let pressure = if case == Case::Full {
            let (socket, _) = Install::bind_udp(session.driver(), ([127, 0, 0, 1], 0).into(),
                socket::Config::for_datagram(None)).expect("owned native pressure socket");
            let flights = session.driver().storage.reborrow().try_flights(
                flight::Need::<Route>::new(flight::Capacity::fixed::<514>()))
                .expect("pressure flights").slots();
            let target = session.driver().driver_ref().targets::<Route>()
                .bind(SlotIndex::MAX, Epoch::INITIAL);
            seen.pressure.set(Some(target));
            Some((Descriptor::from(socket), flights, target))
        } else { None };
        let owner = Owner::<Wire, Route>::try_new(net.connections()).expect("TLS owner");
        let mut wire = endpoint::Config::from(Arc::new(key.server().expect("server policy")))
            .with_send(NonZero::<usize>::MIN.saturating_add(usize::from(
                matches!(case, Case::Updates | Case::Failed))));
        if case == Case::Scoped {
            wire = wire.with_staged(Staged::fixed::<0>()).with_growth(NonZero::<u32>::MIN);
        }
        let Ok(endpoint) = owner.bind(wire);
        let hash = random::HashState::new(&session.driver(), listener::Domain::DEFAULT);
        let watch = listener::Watch::new();
        let prepared = listener::Install::<Route, Bundle<Tcp, Wire, timing::Throughput>, _>
            ::new(net, endpoint).prepare::<_, _, _>(hash, &mut session.driver())
            .expect("prepare actual native listener");
        let listener = prepared.build(App { seen: &seen, budget: &budget,
            bodies: [Some(first), Some(second)], pressure }, &watch, &mut session.driver())
            .expect("install TLS application");
        let sockets = std::array::from_fn::<_, 2, _>(|_| {
            let socket = peer::Peer::at(listener.local_addr())
                .try_read(GUARD).expect("connect local TLS peer");
            socket.write_wait(Some(GUARD)).expect("bounded peer writes");
            socket.set_nodelay(true).expect("local peer nodelay");
            socket
        });
        let mut peers = sockets.each_ref().map(|socket| Peer { socket,
            tls: Peer::client(pubkey).expect("client TLS state"),
        });
        let mut finish = session::Completion::new();
        let result = session.with_quiesce(&mut finish,
            Host::new(Observed { listener, seen: &seen, pending: None }),
            if case == Case::Partial { Duration::ZERO } else { GUARD }, |mut running| {
                let accepted = TEST.try_wait(&mut running, &seen, 2).expect("accept peers");
                if !seen.errors.borrow().is_empty() { return; }
                assert_eq!(accepted, fibers::Wait::Reached);
                for (index, peer) in peers.iter_mut().enumerate() {
                    let mut received = 0;
                    for _ in 0..64 {
                        native::write(&mut peer.tls, peer.socket).expect("client handshake output");
                        if !peer.tls.is_handshaking() { break; }
                        if seen.sent_bytes.get()[index] == received {
                            let want = seen.sent[index].hits() + 1;
                            assert_eq!(TEST.try_wait(&mut running, &seen.sent[index], want).expect("server handshake output"), fibers::Wait::Reached);
                        }
                        let available = seen.sent_bytes.get()[index] - received;
                        assert_ne!(available, 0);
                        let mut input = vec![0; available];
                        peer.socket.read_exact(&mut input).expect("read exact completed ciphertext");
                        native::input(&mut peer.tls, &input).expect("authenticate server handshake");
                        received += available;
                    }
                    assert!(!peer.tls.is_handshaking());
                    native::write(&mut peer.tls, peer.socket).expect("client Finished");
                    if index == 0 && case == Case::Updates {
                        for _ in 0..UPDATES {
                            peer.tls.refresh_traffic_keys().expect("peer KeyUpdate");
                            peer.try_send(b"A").expect("authenticated input during held SEND");
                        }
                    } else {
                        let ready: &[u8] = if index == 0 && case == Case::Scoped { b"second tail" }
                            else if index == 0 { b"A" } else { b"B" };
                        peer.try_send(ready).expect("peer ready");
                    }
                    let expected = if index == 0 && case == Case::Updates { UPDATES }
                        else if index == 0 && case == Case::Scoped { b"second tail".len() } else { 1 };
                    for _ in 0..expected {
                        if seen.input_bytes.get()[index] == expected { break; }
                        let want = seen.input[index].hits() + 1;
                        assert_eq!(TEST.try_wait(&mut running, &seen.input[index], want).expect("authenticated plaintext"), fibers::Wait::Reached);
                    }
                    assert_eq!(seen.input_bytes.get()[index], expected);
                }
                match case {
                    Case::Updates => {
                        assert_eq!(seen.held.hits(), 1);
                        assert_eq!(seen.applied[0].hits(), 0);
                        let before = seen.sent_bytes.get()[0];
                        seen.release.set(true);
                        assert_eq!(TEST.try_wait(&mut running, &seen.applied[0], 1).expect("settle original SEND"), fibers::Wait::Reached);
                        for _ in 0..2 {
                            if seen.sent_bytes.get()[0] - before == 54 { break; }
                            let want = seen.sent[0].hits() + 1;
                            assert_eq!(TEST.try_wait(&mut running, &seen.sent[0], want).expect("coalesced KeyUpdate output"), fibers::Wait::Reached);
                        }
                        assert_eq!(seen.sent_bytes.get()[0] - before, 54);
                        assert_eq!(seen.input_bytes.get()[0], UPDATES);
                        seen.arm(0); seen.arm(1);
                    }
                    Case::Failed => {
                        let mut bad = peers[0].seal(b"bad").expect("bad-tag record source");
                        *bad.last_mut().expect("record tag") ^= 1;
                        peers[0].socket.write_all(&bad).expect("send bad tag");
                        assert_eq!(TEST.try_wait(&mut running, &seen.failures, 1).expect("typed terminal failure"), fibers::Wait::Reached);
                        seen.arm(1);
                    }
                    Case::Partial | Case::Released | Case::Close => {
                        let after = if case == Case::Partial { 2 } else { 1 };
                        seen.hold.set(Some(seen.sent[0].hits() + after));
                        seen.arm(0);
                        assert_eq!(TEST.try_wait(&mut running, &seen.held, 1).expect("retain actual SEND completion"), fibers::Wait::Reached);
                        assert_eq!(seen.returned[0].hits(), 0);
                        if case == Case::Partial {
                            assert_eq!(budget.resident(), PARTIAL_BYTES);
                            seen.arm(1);
                            assert_eq!(TEST.try_wait(&mut running, &seen.deferred, 1).expect("shared admission waits"), fibers::Wait::Reached);
                            assert_eq!(seen.returned[1].hits(), 0);
                            return;
                        }
                        let second = seen.sent[1].hits();
                        seen.arm(1);
                        assert_eq!(TEST.try_wait(&mut running, &seen.activated[1], 1).expect("sibling admission"), fibers::Wait::Reached);
                        assert_eq!(seen.sent[1].hits(), second);
                        if case == Case::Close {
                            seen.arm(1);
                            assert_eq!(TEST.try_wait(&mut running, &seen.activated[1], 2).expect("repeat parked close"), fibers::Wait::Reached);
                            assert_eq!(seen.sent[1].hits(), second);
                        }
                        seen.release.set(true);
                    }
                    Case::Full => {
                        seen.arm(0);
                        assert_eq!(TEST.try_wait(&mut running, &seen.closed[0], 1).expect("first response retires"), fibers::Wait::Reached);
                        seen.arm(1);
                        assert_eq!(TEST.try_wait(&mut running, &seen.activated[1], 1).expect("close under native Full"), fibers::Wait::Reached);
                        assert_eq!(TEST.try_wait(&mut running, &seen.drained, seen.pressured.get()).expect("all pressure completions"), fibers::Wait::Reached);
                    }
                    Case::Scoped => {
                        let mut first = peers[0].seal(FIRST).expect("fragmented record");
                        let last = first.pop().expect("record last byte");
                        let prior = seen.native_bytes.get()[0];
                        peers[0].socket.write_all(&first).expect("send incomplete record");
                        for _ in 0..first.len() {
                            if seen.native_bytes.get()[0] - prior == first.len() { break; }
                            let want = seen.native_input[0].hits() + 1;
                            assert_eq!(TEST.try_wait(&mut running, &seen.native_input[0], want).expect("consume exact prefix"), fibers::Wait::Reached);
                        }
                        assert_eq!(seen.native_bytes.get()[0] - prior, first.len());
                        assert_eq!(seen.staged.hits(), 0);
                        let mut suffix = vec![last];
                        suffix.extend_from_slice(&peers[0].seal(SIBLING).expect("following record"));
                        assert!(suffix.len() < FIRST.len());
                        peers[0].socket.write_all(&suffix).expect("complete stage and send following record");
                        assert_eq!(TEST.try_wait(&mut running, &seen.staged, 1).expect("retain staged head"), fibers::Wait::Reached);
                        assert_eq!(seen.replayed.hits(), 0);
                        assert_eq!(seen.retained.borrow().as_ref().expect("staged owner").as_slice(), FIRST);
                        if let Some(previous) = seen.previous.borrow_mut().take() {
                            assert_eq!(previous.as_slice(), b"second tail");
                            drop(previous);
                        }
                        if seen.sibling.get().is_null() {
                            let before = seen.input[0].hits();
                            drop(seen.retained.borrow_mut().take().expect("last staging owner"));
                            assert_eq!(TEST.try_wait(&mut running, &seen.input[0], before + 1).expect("following head after staging release"), fibers::Wait::Reached);
                        }
                        assert!(seen.blocked.get());
                        seen.blocked.set(false);
                        seen.targets.get()[0].expect("same connection").wake();
                        assert_eq!(TEST.try_wait(&mut running, &seen.replayed, 1).expect("replay exact pending head"), fibers::Wait::Reached);
                        let native_before = seen.native_input[0].hits();
                        let input_before = seen.input[0].hits();
                        let retained = seen.retained.borrow_mut().take();
                        peers[0].try_send(AFTER).expect("next input after pending head");
                        if let Some(retained) = retained {
                            assert_eq!(TEST.try_wait(&mut running, &seen.native_input[0], native_before + 1).expect("park next native input"), fibers::Wait::Reached);
                            assert_eq!(seen.input_bytes.get()[0], b"second tail".len());
                            assert_eq!(retained.as_slice(), FIRST);
                            drop(retained);
                        }
                        assert_eq!(TEST.try_wait(&mut running, &seen.input[0], input_before + 1).expect("receive after last staging owner"), fibers::Wait::Reached);
                        assert_eq!(seen.input_bytes.get()[0], b"second tail".len() + AFTER.len());
                        assert_eq!(seen.replayed.hits(), 1);
                        seen.arm(0); seen.arm(1);
                    }
                }
                for index in 0..2 {
                    assert_eq!(TEST.try_wait(&mut running, &seen.closed[index], 1).expect("native connection retirement"), fibers::Wait::Reached);
                }
            });
        let errors = seen.errors.take();
        if !errors.is_empty() {
            assert!(
                result.is_ok() || case == Case::Partial && matches!(&result,
                    Err(session::Error::Quiesce { output: (),
                        drive: drive::Error::QuiescenceTimeout, disarm: None })),
                "acceptance cleanup: {result:?}; errors: {errors:?}",
            );
            outcome = Err(errors);
            return;
        }
        if case == Case::Partial {
            assert!(matches!(result, Err(session::Error::Quiesce { output: (),
                drive: drive::Error::QuiescenceTimeout, disarm: None })));
            assert_eq!(seen.returned[0].hits(), 1);
            assert_eq!(seen.returned[1].hits(), 0);
        } else {
            assert!(result.is_ok());
            for (index, peer) in peers.iter_mut().enumerate() {
                if index == 0 && case == Case::Failed {
                    assert!(matches!(peer.try_recv(), Err(native::Error::Tls(
                        rustls::Error::AlertReceived(rustls::AlertDescription::BadRecordMac)))));
                    continue;
                }
                let expected: &[u8] = if index == 1 && matches!(case, Case::Close | Case::Full) {
                    &[]
                } else if index == 0 { b"first reply" } else { b"second reply" };
                let mut bytes = Vec::new();
                loop {
                    match peer.try_recv() {
                        Ok(part) => bytes.extend(part),
                        Err(native::Error::Closed) => break,
                        Err(cause) => {
                            outcome = Err(vec![cause]);
                            return;
                        }
                    }
                }
                assert_eq!(bytes, expected);
                assert_eq!(peer.socket.read(&mut [0; 1]).expect("native EOF"), 0);
            }
        }
        assert_eq!(budget.resident(), 0);
    }), |_| {},
        |result| { result.as_ref().map_err(dope_test::scope::Error::cause).expect("driver scope"); });
    outcome
}
