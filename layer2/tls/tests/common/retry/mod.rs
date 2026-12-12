use crate::common::{Reported, fiber::Peer, native, state};
use dope::core::{
    dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
    driver::{
        life::{creation::Cause, domain},
        result::SubmitError,
        retained::flight,
        route::{self, KeyTag, indices::SlotIndex, kind::Class},
        schedule::ready,
        settings::{self, claim::Needs, errors},
        storage::Value,
    },
    executor::{self, Build as _, drive, session},
    io::{
        fd::handles::Descriptor,
        socket::{self, install, option},
    },
};
use dope::manifold::{
    self,
    app::{creation, env::Bundle, receive},
    network::{
        conn::egress::Failure,
        listener::{
            self,
            config::Config,
            conn::{self, write::body},
            topology::Layout,
        },
        wire::domain::Owner,
    },
    timing,
};
use dope::net::{
    self,
    link::egress,
    tcp::{StreamConfig, Tcp},
};
use dope::runtime::random;
use dope_test::{
    fibers::{self, TEST},
    harness::{
        GUARD, peer,
        signals::{LocalGate, Progress},
    },
    reclaim::{self, Reports},
};
use dope_tls::{
    config::keys::Identity,
    tls::{Tls, endpoint, endpoint::layout::Staged},
};
use o3::{
    alloc,
    base::num::Epoch,
    buffer::{
        hold, resident, storage,
        write::{self, SpareExt as _, consume::scope},
    },
    mem::credit,
};
use rustls::ServerConnection;
use std::marker;
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    io::{self, Read as _},
    net::Shutdown,
    num::NonZero,
    sync::Arc,
    time::Duration,
};

mod server;

type Route = KeyTag<0>;
type Wire<P> = Tls<ServerConnection, P>;
type Body<'d> = storage::Shared<resident::State<'d>>;
const PARTIAL_BYTES: usize = 512 * 1024;
const PRESSED_BYTES: usize = 300_000;
const FLIGHT_BYTES: usize = 4 * (5 + (1 << 14) + 256);
const FIRST: &[u8] = &[b's'; 512];
const SIBLING: &[u8] = b"provided";
const AFTER: &[u8] = b"after";
const UPDATES: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    Partial,
    Updates,
    Failed,
    Released,
    Close,
    Full,
    Scoped,
    Flights(usize),
    Pressed,
}

impl Case {
    fn pattern(self) -> Option<Vec<u8>> {
        let bytes = match self {
            Case::Flights(bytes) => bytes,
            Case::Pressed => PRESSED_BYTES,
            _ => return None,
        };
        Some((0..bytes).map(|at| (at % 251) as u8).collect())
    }
}

#[derive(Debug)]
pub enum Wait {
    Held,
    Shutdown(u32),
    Pressure,
    WriteShutdown,
    Closed(usize),
}

pub enum Error {
    Startup(String),
    Native(native::Error),
    Config(manifold::ConfigError),
    Claim(errors::Claim),
    Resident(resident::Reuse),
    Charge(credit::Error),
    Buffer(storage::AllocError),
    Bind(install::Error),
    Allocation(alloc::Error),
    Resource(net::Resource),
    Creation(creation::Error),
    Peer(peer::Error),
    Tls(dope_tls::Error),
    Protocol(rustls::Error),
    Retain(hold::Error),
    Cursor(scope::Error),
    Body(Failure),
    Submit(SubmitError),
    Admit(body::Error),
    Drive(fibers::Run),
    Wait(Wait, fibers::Run),
    Reclaim(reclaim::Error),
    Unexpected(Reported),
    Target(usize),
    Response(usize),
    Send,
    Receive,
    Tag,
    Suffix,
    Staging,
    Session(session::Error<Infallible>),
    Shutdown(Option<session::Shutdown>),
}

#[derive(Default)]
struct Activity {
    ready: LocalGate,
    bytes: Cell<usize>,
    ends: RefCell<Vec<usize>>,
}

impl Activity {
    fn record(&self, bytes: usize) {
        self.bytes.set(self.bytes.get() + bytes);
        self.ends.borrow_mut().push(self.bytes.get());
        self.ready.handle().hit();
    }

    fn wait<'d>(
        &self,
        running: &mut session::App<'_, '_, 'd, impl executor::raw::App<'d>, Reports<1>>,
        bytes: usize,
        limit: usize,
        missing: Error,
    ) -> Result<(), Error> {
        let ready = self.ready.handle();
        for _ in 0..limit {
            if self.bytes.get() == bytes {
                break;
            }
            TEST.try_wait(running, &ready, ready.hits() + 1)?;
        }
        if self.bytes.get() == bytes {
            Ok(())
        } else {
            Err(missing)
        }
    }
}

#[derive(Default)]
struct Output {
    count: Activity,
    applied: LocalGate,
    armed: Cell<bool>,
    started: LocalGate,
    returned: LocalGate,
    address: Cell<*const u8>,
}

#[derive(Default)]
struct Connection<'d> {
    id: Cell<Option<conn::Id<'d, Route>>>,
    target: Cell<Option<ready::Target<'d>>>,
    input: Activity,
    native: Activity,
    output: Output,
    closed: LocalGate,
}

#[derive(Default)]
struct Delayed {
    at: Cell<Option<u32>>,
    held: LocalGate,
    release: Cell<bool>,
    deferred: LocalGate,
}

#[derive(Default)]
struct Pressure<'d> {
    target: Cell<Option<route::Target<'d, Route>>>,
    admitted: Cell<u32>,
    drained: LocalGate,
}

struct Scoped<'d> {
    native: Cell<*const u8>,
    blocked: Cell<bool>,
    retained: RefCell<Result<Option<storage::Shared>, Body<'d>>>,
    previous: RefCell<Option<Body<'d>>>,
    sibling: Cell<*const u8>,
    staged: LocalGate,
    replayed: LocalGate,
}
impl Scoped<'_> {
    fn take(&self) -> Option<storage::Shared> {
        self.retained
            .borrow_mut()
            .as_mut()
            .ok()
            .and_then(Option::take)
    }
}

impl Default for Scoped<'_> {
    fn default() -> Self {
        Self {
            native: Cell::default(),
            blocked: Cell::default(),
            retained: RefCell::new(Ok(None)),
            previous: RefCell::default(),
            sibling: Cell::default(),
            staged: LocalGate::default(),
            replayed: LocalGate::default(),
        }
    }
}

struct Seen<'d> {
    case: Case,
    errors: RefCell<Vec<Error>>,
    links: [Connection<'d>; 2],
    write_shutdown: LocalGate,
    delayed: Delayed,
    pressure: Pressure<'d>,
    scoped: Scoped<'d>,
    failures: LocalGate,
}
impl<'d> Seen<'d> {
    fn new(case: Case) -> Self {
        Self {
            case,
            errors: RefCell::default(),
            links: Default::default(),
            write_shutdown: LocalGate::default(),
            delayed: Delayed {
                at: Cell::new(matches!(case, Case::Updates).then_some(1)),
                ..Default::default()
            },
            pressure: Pressure::default(),
            scoped: Scoped::default(),
            failures: LocalGate::default(),
        }
    }

    fn exercise(
        &self,
        running: &mut session::App<'_, '_, 'd, impl executor::raw::App<'d>, Reports<1>>,
        peers: &mut [Peer<'_>; 2],
        budget: &resident::Budget<'d>,
    ) -> Result<(), Error> {
        let case = self.case;
        let accepted = TEST.try_wait(running, self, 2);
        if let Err(error @ (fibers::Run::Drive(_) | fibers::Run::Timer(_))) = accepted {
            return Err(Error::Drive(error));
        }
        if !self.errors.borrow().is_empty() {
            return Ok(());
        }
        accepted?;
        let mut consumed = [0; 2];
        for (index, peer) in peers.iter_mut().enumerate() {
            let link = &self.links[index];
            let sent = &link.output.count;
            let received = &mut consumed[index];
            for _ in 0..64 {
                native::write(&mut peer.tls, peer.socket)?;
                if !peer.tls.is_handshaking() {
                    break;
                }
                if sent.bytes.get() == *received {
                    let want = sent.ready.handle().hits() + 1;
                    TEST.try_wait(running, &sent.ready.handle(), want)?;
                }
                let ready = sent.bytes.get() - *received;
                if ready == 0 {
                    return Err(Error::Send);
                }
                let mut input = vec![0; ready];
                peer.socket.read_exact(&mut input)?;
                native::input(&mut peer.tls, &input)?;
                *received += ready;
            }
            if peer.tls.is_handshaking() {
                return Err(Error::Native(native::Error::Handshake));
            }
            native::write(&mut peer.tls, peer.socket)?;
            let expected = if index == 0 && case == Case::Updates {
                for _ in 0..UPDATES {
                    peer.tls.refresh_traffic_keys().map_err(Error::Protocol)?;
                    peer.try_send(b"A")?;
                }
                UPDATES
            } else {
                let ready: &[u8] = match (index, case) {
                    (0, Case::Scoped) => b"second tail",
                    (0, _) => b"A",
                    _ => b"B",
                };
                peer.try_send(ready)?;
                ready.len()
            };
            link.input
                .wait(running, expected, expected, Error::Receive)?;
        }
        let [primary, sibling] = &self.links;
        match case {
            Case::Flights(_) | Case::Pressed => {
                self.arm(0)?;
                self.flights(running, &mut peers[0], consumed[0])?;
                self.arm(1)?;
            }
            Case::Updates => {
                if self.delayed.held.handle().hits() != 1
                    || primary.output.applied.handle().hits() != 0
                {
                    return Err(Error::Send);
                }
                let before = primary.output.count.bytes.get();
                self.delayed.release.set(true);
                TEST.try_wait(running, &primary.output.applied.handle(), 1)?;
                primary
                    .output
                    .count
                    .wait(running, before + 54, 2, Error::Send)?;
                if primary.input.bytes.get() != UPDATES {
                    return Err(Error::Receive);
                }
                self.arm(0)?;
                self.arm(1)?;
            }
            Case::Failed => {
                let mut bad = peers[0].seal(b"bad")?;
                *bad.last_mut().ok_or(Error::Tag)? ^= 1;
                peers[0].socket.write_all(&bad)?;
                TEST.try_wait(running, &self.failures.handle(), 1)?;
                self.arm(1)?;
            }
            Case::Partial | Case::Released | Case::Close => {
                let after = if case == Case::Partial { 2 } else { 1 };
                self.delayed
                    .at
                    .set(Some(primary.output.count.ready.handle().hits() + after));
                self.arm(0)?;
                TEST.try_wait(running, &self.delayed.held.handle(), 1)
                    .map_err(|cause| Error::Wait(Wait::Held, cause))?;
                if primary.output.returned.handle().hits() != 0 {
                    return Err(Error::Response(0));
                }
                if case == Case::Partial {
                    if budget.resident() != PARTIAL_BYTES {
                        return Err(Error::Staging);
                    }
                    self.arm(1)?;
                    TEST.try_wait(running, &self.delayed.deferred.handle(), 1)?;
                    if sibling.output.returned.handle().hits() != 0 {
                        return Err(Error::Response(1));
                    }
                    return Ok(());
                }
                let sent = sibling.output.count.ready.handle().hits();
                let attempts = if case == Case::Close { 2 } else { 1 };
                for attempt in 1..=attempts {
                    self.arm(1)?;
                    TEST.try_wait(running, &sibling.output.started.handle(), attempt)
                        .map_err(|cause| Error::Wait(Wait::Shutdown(attempt), cause))?;
                    if sibling.output.count.ready.handle().hits() != sent {
                        return Err(Error::Send);
                    }
                }
                self.delayed.release.set(true);
            }
            Case::Full => {
                self.arm(0)?;
                TEST.try_wait(running, &primary.closed.handle(), 1)
                    .map_err(|cause| Error::Wait(Wait::Closed(0), cause))?;
                self.arm(1)?;
                TEST.try_wait(running, &sibling.output.started.handle(), 1)
                    .map_err(|cause| Error::Wait(Wait::Shutdown(1), cause))?;
                TEST.try_wait(
                    running,
                    &self.pressure.drained.handle(),
                    self.pressure.admitted.get(),
                )
                .map_err(|cause| Error::Wait(Wait::Pressure, cause))?;
            }
            Case::Scoped => {
                let mut first = peers[0].seal(FIRST)?;
                let last = first.pop().ok_or(Error::Suffix)?;
                let prior = primary.native.bytes.get();
                peers[0].socket.write_all(&first)?;
                primary
                    .native
                    .wait(running, prior + first.len(), first.len(), Error::Receive)?;
                if self.scoped.staged.handle().hits() != 0 {
                    return Err(Error::Staging);
                }
                let mut suffix = vec![last];
                suffix.extend_from_slice(&peers[0].seal(SIBLING)?);
                if suffix.len() >= FIRST.len() {
                    return Err(Error::Suffix);
                }
                peers[0].socket.write_all(&suffix)?;
                TEST.try_wait(running, &self.scoped.staged.handle(), 1)?;
                if self.scoped.replayed.handle().hits() != 0 {
                    return Err(Error::Staging);
                }
                {
                    let retained = self.scoped.retained.borrow();
                    match retained.as_ref() {
                        Ok(Some(owner)) if owner.as_ref() == FIRST => {}
                        Ok(_) => return Err(Error::Staging),
                        Err(_) => return Ok(()),
                    }
                }
                if let Some(previous) = self.scoped.previous.borrow_mut().take()
                    && previous.as_ref() != b"second tail"
                {
                    return Err(Error::Staging);
                }
                if self.scoped.sibling.get().is_null() {
                    let before = primary.input.ready.handle().hits();
                    drop(self.scoped.take().ok_or(Error::Staging)?);
                    TEST.try_wait(running, &primary.input.ready.handle(), before + 1)?;
                }
                if !self.scoped.blocked.get() {
                    return Err(Error::Staging);
                }
                self.scoped.blocked.set(false);
                primary.target.get().ok_or(Error::Target(0))?.wake();
                TEST.try_wait(running, &self.scoped.replayed.handle(), 1)?;
                let native = primary.native.ready.handle().hits();
                let input = primary.input.ready.handle().hits();
                let retained = self.scoped.take();
                peers[0].try_send(AFTER)?;
                if let Some(retained) = retained {
                    TEST.try_wait(running, &primary.native.ready.handle(), native + 1)?;
                    if primary.input.bytes.get() != b"second tail".len() {
                        return Err(Error::Receive);
                    }
                    if retained.as_ref() != FIRST {
                        return Err(Error::Staging);
                    }
                }
                TEST.try_wait(running, &primary.input.ready.handle(), input + 1)?;
                if primary.input.bytes.get() != b"second tail".len() + AFTER.len() {
                    return Err(Error::Receive);
                }
                if self.scoped.replayed.handle().hits() != 1 {
                    return Err(Error::Staging);
                }
                self.arm(0)?;
                self.arm(1)?;
            }
        }
        if matches!(case, Case::Close | Case::Full) {
            TEST.try_wait(running, &self.write_shutdown.handle(), 1)
                .map_err(|cause| Error::Wait(Wait::WriteShutdown, cause))?;
            let peer = &mut peers[1];
            peer.tls.send_close_notify();
            native::write(&mut peer.tls, peer.socket)?;
            peer.socket.shutdown(Shutdown::Write)?;
        }
        for (index, link) in self.links.iter().enumerate() {
            TEST.try_wait(running, &link.closed.handle(), 1)
                .map_err(|cause| Error::Wait(Wait::Closed(index), cause))?;
        }
        Ok(())
    }

    fn flights(
        &self,
        running: &mut session::App<'_, '_, 'd, impl executor::raw::App<'d>, Reports<1>>,
        peer: &mut Peer<'_>,
        base: usize,
    ) -> Result<(), Error> {
        let sent = &self.links[0].output.count;
        let want = self.case.pattern().ok_or(Error::Response(0))?;
        let mut wire = Vec::new();
        let mut plain = Vec::new();
        while plain.len() < want.len() {
            if sent.bytes.get() == base + wire.len() {
                let next = sent.ready.handle().hits() + 1;
                TEST.try_wait(running, &sent.ready.handle(), next)?;
            }
            let mut input = vec![0; sent.bytes.get() - base - wire.len()];
            peer.socket.read_exact(&mut input)?;
            wire.extend_from_slice(&input);
            let mut rest = input.as_slice();
            while !rest.is_empty() {
                if peer.tls.read_tls(&mut rest).map_err(native::Error::Io)? == 0 {
                    return Err(Error::Receive);
                }
                peer.tls.process_new_packets().map_err(Error::Protocol)?;
                match peer.tls.reader().read_to_end(&mut plain) {
                    Err(cause) if cause.kind() != io::ErrorKind::WouldBlock => {
                        return Err(Error::Native(native::Error::Io(cause)));
                    }
                    _ => {}
                }
            }
        }
        if plain != want {
            return Err(Error::Response(0));
        }
        let mut edges = vec![base];
        let mut at = 0;
        while let Some(&[_, _, _, high, low]) = wire.get(at..at + 5) {
            at += 5 + usize::from(u16::from_be_bytes([high, low]));
            edges.push(base + at);
        }
        let ends = sent.ends.borrow();
        let ends = ends.iter().filter(|&&end| end > base);
        let mut last = base;
        let mut split = 0;
        for &end in ends {
            if end - last > FLIGHT_BYTES {
                return Err(Error::Send);
            }
            split += usize::from(!edges.contains(&end));
            last = end;
        }
        match (self.case, split) {
            (Case::Pressed, 0) => Err(Error::Staging),
            (Case::Pressed, _) | (_, 0) => Ok(()),
            _ => Err(Error::Staging),
        }
    }

    fn index<C: Class>(&self, target: route::Erased<'d, C>) -> Option<usize> {
        self.links.iter().position(|link| {
            link.id
                .get()
                .is_some_and(|id| id.target().operation::<C>().matches(target))
        })
    }

    fn fail(&self, error: Error) {
        self.errors.borrow_mut().push(error);
    }

    fn arm(&self, index: usize) -> Result<(), Error> {
        let link = &self.links[index];
        link.output.armed.set(true);
        link.target.get().ok_or(Error::Target(index))?.wake();
        Ok(())
    }
}

impl From<fibers::Run> for Error {
    fn from(error: fibers::Run) -> Self {
        Self::Drive(error)
    }
}

impl From<native::Error> for Error {
    fn from(error: native::Error) -> Self {
        Self::Native(error)
    }
}

impl From<peer::Error> for Error {
    fn from(error: peer::Error) -> Self {
        Self::Peer(error)
    }
}

impl Progress for Seen<'_> {
    fn hits(&self) -> u32 {
        let count = self
            .links
            .iter()
            .filter(|link| link.id.get().is_some())
            .count();
        (count as u32).saturating_add(self.errors.borrow().len() as u32)
    }
}

fn connect<'socket>(address: peer::Peer) -> Result<peer::Stream<'socket>, peer::Error> {
    let socket = address.try_read(GUARD)?;
    socket.write_wait(Some(GUARD))?;
    socket.set_nodelay(true)?;
    Ok(socket)
}

impl Case {
    pub fn run(self) -> Result<(), (Self, String)> {
        self.exercise().map_err(|failure| {
            let cause = match failure {
                Error::Startup(cause) => cause,
                Error::Drive(cause) => format!("driver {cause:?}"),
                Error::Wait(stage, cause) => format!("{stage:?} {cause:?}"),
                Error::Session(error) => format!("session {:?}", error.cause()),
                Error::Shutdown(shutdown) => format!(
                    "session {:?}",
                    shutdown
                        .as_ref()
                        .map(session::Shutdown::cause::<Infallible>)
                ),
                error => format!("{:?}", std::mem::discriminant(&error)),
            };
            (self, cause)
        })
    }

    fn exercise(self) -> Result<(), Error> {
        let key = Identity::from_seed(&state::SEED).map_err(Error::Tls)?;
        let pubkey = key.public_key();
        let wire = endpoint::Config::from(Arc::new(key.server().map_err(Error::Tls)?)).with_send(
            NonZero::<usize>::MIN
                .saturating_add(usize::from(matches!(self, Case::Updates | Case::Failed))),
        );
        if self == Case::Scoped {
            self.with_wire(
                wire.with_staged(Staged::fixed::<0>())
                    .with_growth(NonZero::<u32>::MIN),
                pubkey,
            )
        } else {
            self.with_wire(wire, pubkey)
        }
    }

    fn with_wire<P: endpoint::ReceivePool>(
        self,
        wire: endpoint::Config<ServerConnection, P>,
        pubkey: [u8; 32],
    ) -> Result<(), Error> {
        let case = self;
        let net = Config::<Tcp> {
            max_connections: 2,
            per_ip: None,
            direct_flights: 0.into(),
            bind: ([127, 0, 0, 1], 0).into(),
            backlog: socket::Backlog::fixed::<2>(),
            stream: StreamConfig {
                send_buffer_size: if case == Case::Pressed {
                    option::Buffer::try_from(1024_usize).ok()
                } else {
                    None
                },
                ..Default::default()
            },
            transport: Default::default(),
            egress: if case == Case::Partial {
                egress::Config::shared(egress::Credit::fixed::<1, { PARTIAL_BYTES as u32 }>())
            } else {
                egress::Config::shared(egress::Credit::fixed::<4, { PARTIAL_BYTES as u32 }>())
            },
        }
        .try_prepare()
        .map_err(Error::Config)?;
        let layout =
            Layout::<Route, receive::Delivery<receive::Scoped, true, true>>::new(net.connections());
        let config = Needs::from_tree(&layout)
            .and_then(|needs| needs.resolve::<timing::Throughput>())
            .map_err(Error::Claim)?;
        let mut reports = Reports::new(config, [<Route as route::Tag>::ROUTE]);
        let config = config
            .with_queues(state::QUEUES)
            .with_receive(settings::Receive::fixed::<8, 4096>());
        let owner = Owner::<Wire<P>, Route>::try_new(net.connections()).map_err(Error::Resource)?;
        let mut place = domain::Place::default();
        let result = ()
            .try_build(config, &mut place)
            .map_err(|error| {
                Error::Startup(format!("{:?}", Cause::<Infallible>::Create(error.kind())))
            })?
            .run(
                Value::new(owner),
                wire,
                |wire,
                 storage,
                 session,
                 domains: &mut (resident::Domain, resident::Domain),
                 seed| {
                    let (seed, routes) = seed.split();
                    let route = routes.split().1.rank::<0>();
                    let seen = Seen::new(case);
                    let budget = domains
                        .0
                        .try_budget(PARTIAL_BYTES, seed.split().1)
                        .map_err(Error::Resident)?
                        .any();
                    let first = if case == Case::Partial {
                        let charge = budget.try_charge(PARTIAL_BYTES).map_err(Error::Charge)?;
                        let mut body = storage::Owned::try_charge(charge).map_err(Error::Buffer)?;
                        let mut spare = body.spare();
                        spare.fill(b'x');
                        write::Commit::commit(spare);
                        storage::Shared::<resident::State<'_>>::from(body)
                    } else if let Some(pattern) = case.pattern() {
                        Body::from(storage::Shared::try_copy(&pattern).map_err(Error::Buffer)?)
                    } else {
                        Body::from(b"first reply".as_slice())
                    };
                    let second = Body::from(b"second reply".as_slice());
                    seen.links[0].output.address.set(first.as_ref().as_ptr());
                    seen.links[1].output.address.set(second.as_ref().as_ptr());
                    let pressure = if case == Case::Full {
                        let (socket, _) = install::Install::bind_udp(
                            session.driver(),
                            ([127, 0, 0, 1], 0).into(),
                            socket::Config::<false>::for_datagram(None),
                        )
                        .map_err(Error::Bind)?;
                        let flights = session
                            .driver()
                            .storage()
                            .try_flights(flight::Need::<Route>::new(
                                flight::Capacity::fixed::<514>(),
                            ))
                            .map_err(Error::Allocation)?
                            .slots();
                        let target = session
                            .driver()
                            .driver_ref()
                            .targets::<Route>()
                            .bind(SlotIndex::MAX, Epoch::INITIAL);
                        seen.pressure.target.set(Some(target));
                        Some((Descriptor::from(socket), flights, target))
                    } else {
                        None
                    };
                    let Ok(endpoint) = storage.pinned().get_ref().bind(wire);
                    let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
                    let watch = listener::Watch::new();
                    let prepared = listener::Install::<
                        Route,
                        Bundle<Tcp, Wire<P>, timing::Throughput>,
                        _,
                    >::new(net, endpoint)
                    .prepare::<_, _, _>(hash, session.driver(), route)
                    .map_err(Error::Creation)?;
                    let listener = prepared
                        .build(
                            server::Server {
                                seen: &seen,
                                budget: &budget,
                                bodies: [Some(first), Some(second)],
                                pressure,
                                pool: marker::PhantomData,
                            },
                            &watch,
                            session.driver(),
                            &mut domains.1,
                        )
                        .map_err(Error::Creation)?;
                    let address = peer::Peer::at(listener.local_addr());
                    let sockets = [connect(address)?, connect(address)?];
                    let mut peers = [
                        Peer::try_new(&sockets[0], pubkey)?,
                        Peer::try_new(&sockets[1], pubkey)?,
                    ];
                    let result = session::OBSERVE.run(
                        session,
                        server::Observed {
                            listener,
                            seen: &seen,
                            pending: None,
                        },
                        if case == Case::Partial {
                            Duration::ZERO
                        } else {
                            GUARD
                        },
                        |running| seen.exercise(running, &mut peers, &budget),
                    );
                    let retained = seen.scoped.retained.replace(Ok(None));
                    if retained.is_err() {
                        seen.fail(Error::Staging);
                    }
                    drop(retained);
                    if let Some(error) = seen.errors.into_inner().into_iter().next() {
                        return Err(error);
                    }
                    let (output, shutdown) = result.map_err(Error::Session)?;
                    output?;
                    match (case, shutdown) {
                        (
                            Case::Partial,
                            Some(session::Shutdown {
                                drive: drive::Error::QuiescenceTimeout,
                                disarm: None,
                            }),
                        ) => {}
                        (case, None) if case != Case::Partial => {}
                        (_, shutdown) => return Err(Error::Shutdown(shutdown)),
                    }
                    if case == Case::Partial {
                        if seen.links[0].output.returned.handle().hits() != 1 {
                            return Err(Error::Response(0));
                        }
                        if seen.links[1].output.returned.handle().hits() != 0 {
                            return Err(Error::Response(1));
                        }
                    } else {
                        for (index, peer) in peers.iter_mut().enumerate() {
                            if index == 0 && case == Case::Failed {
                                match peer.try_recv() {
                                    Err(native::Error::Tls(rustls::Error::AlertReceived(
                                        rustls::AlertDescription::BadRecordMac,
                                    ))) => {}
                                    Err(cause) => return Err(Error::Native(cause)),
                                    Ok(_) => return Err(Error::Receive),
                                }
                                continue;
                            }
                            let closed = index == 1 && matches!(case, Case::Close | Case::Full);
                            let expected: &[u8] = if closed
                                || index == 0 && matches!(case, Case::Flights(_) | Case::Pressed)
                            {
                                &[]
                            } else if index == 0 {
                                b"first reply"
                            } else {
                                b"second reply"
                            };
                            let mut bytes = Vec::new();
                            loop {
                                match peer.try_recv() {
                                    Ok(part) => bytes.extend(part),
                                    Err(native::Error::Closed) => break,
                                    Err(cause) => return Err(Error::Native(cause)),
                                }
                            }
                            if bytes != expected {
                                return Err(Error::Response(index));
                            }
                            if closed
                                && !peer
                                    .tls
                                    .process_new_packets()
                                    .map_err(Error::Protocol)?
                                    .peer_has_closed()
                            {
                                return Err(Error::Receive);
                            }
                            if peer.socket.read(&mut [0; 1])? != 0 {
                                return Err(Error::Receive);
                            }
                        }
                    }
                    if budget.resident() != 0 {
                        return Err(Error::Staging);
                    }
                    Ok(())
                },
                &mut reports,
            )
            .map_err(|error| Error::Startup(format!("{:?}", Cause::Domain(error.cause()))))?;
        for event in reports.into_events().map_err(Error::Reclaim)? {
            if case == Case::Partial {
                match &event {
                    Reclaimed::Send { result: Ok(_), .. } => continue,
                    Reclaimed::Send {
                        result: Err(error), ..
                    }
                    | Reclaimed::Recv {
                        result: Err(error),
                        flow: Flow::Last,
                        ..
                    } if error.is_canceled() => continue,
                    _ => {}
                }
            }
            return Err(Error::Unexpected(event));
        }
        result
    }
}
