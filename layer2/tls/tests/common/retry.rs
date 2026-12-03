use dope::core::executor::Build as _;
use dope::core::{executor::session::Session, io::event::Dispatch};
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    marker::PhantomData,
    mem::MaybeUninit,
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};

use crate::common::{fiber::Peer, native, state};
use dope::core::{
    driver::{
        self,
        life::{self, creation::Cause, finish},
        result::{SubmitCause, SubmitError},
        retained::flight,
        route::indices::SlotIndex,
        route::{self, Epoch, KeyTag, kind},
        schedule::{self, ready},
        settings::{self, claim::Needs, errors},
        storage::{Exhausted, Resident},
    },
    executor::{self, drive, session},
    io::{self, event, fd::handles::Descriptor, socket, socket::install},
    random::Seed,
};
use dope::manifold::{
    self,
    app::{
        creation,
        env::Bundle,
        receive::{self, limits},
    },
    network::{
        connection::egress::{Pending, exec},
        listener::{
            self,
            config::Config,
            conn::{
                self,
                write::{Deferred, body},
            },
            handler::{self, failures},
            topology::Layout,
        },
        wire::{domain::Owner, open, receive::scoped, terminal},
    },
    timing,
};
use dope::net::{self, link::egress, tcp::Tcp};
use dope::runtime::random;
use dope_test::{
    fibers::{self, TEST},
    harness::{
        GUARD, peer,
        signals::{Gate, Progress},
    },
};
use dope_tls::tls::{Tls, endpoint, endpoint::layout::Staged, roles::Server};
use o3::{
    alloc,
    buffer::{
        self, Residency as _, bytes,
        hold::{self, limits::Bound},
        resident::{self, bound::Unbounded},
        storage,
        write::{self, SpareExt as _, consume::scope},
    },
    depot::array::init,
    mem::{credit, slot},
};

type Route = KeyTag<0>;
type Wire = Tls<Server>;
type Body<'d> = storage::Shared<resident::State<'d>>;
type Mode = exec::Fallible;
type Ctx<'a, 'w, 'd> = conn::Ctx<'a, 'w, 'd, Route, Wire, Body<'d>, u8, Mode>;
const PARTIAL_BYTES: usize = 128 * 1024;
const FIRST: &[u8] = &[b's'; 512];
const SIBLING: &[u8] = b"provided";
const AFTER: &[u8] = b"after";
const UPDATES: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Case {
    Partial,
    Updates,
    Failed,
    Released,
    Close,
    Full,
    Scoped,
}

pub enum Error {
    Native(native::Error),
    Config(manifold::ConfigError),
    Claim(errors::Claim),
    Resident(Exhausted),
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
    Body(body::Failure),
    Submit(SubmitError),
    Admit(body::Error),
    Drive(fibers::Run),
    Target(usize),
    Response(usize),
    Send,
    Receive,
    Tag,
    Suffix,
    Staging,
    Session {
        result: Box<session::Result<Result<(), Error>>>,
        events: Vec<Error>,
    },
}

#[derive(Default)]
struct Activity {
    ready: Gate,
    bytes: Cell<usize>,
}

#[derive(Default)]
struct Output {
    count: Activity,
    applied: Gate,
    armed: Cell<bool>,
    started: Gate,
    returned: Gate,
    address: Cell<*const u8>,
}

#[derive(Default)]
struct Connection<'d> {
    id: Cell<Option<conn::Id<'d, Route>>>,
    target: Cell<Option<ready::Target<'d>>>,
    input: Activity,
    native: Activity,
    output: Output,
    closed: Gate,
}

#[derive(Default)]
struct Delayed {
    at: Cell<Option<u32>>,
    held: Gate,
    release: Cell<bool>,
    deferred: Gate,
}

#[derive(Default)]
struct Pressure<'d> {
    target: Cell<Option<route::Target<'d, Route>>>,
    admitted: Cell<u32>,
    drained: Gate,
}

struct Scoped<'d> {
    native: Cell<*const u8>,
    blocked: Cell<bool>,
    retained: RefCell<Result<Option<storage::Shared>, Body<'d>>>,
    previous: RefCell<Option<Body<'d>>>,
    sibling: Cell<*const u8>,
    staged: Gate,
    replayed: Gate,
}
impl Default for Scoped<'_> {
    fn default() -> Self {
        Self {
            native: Cell::default(),
            blocked: Cell::default(),
            retained: RefCell::new(Ok(None)),
            previous: RefCell::default(),
            sibling: Cell::default(),
            staged: Gate::default(),
            replayed: Gate::default(),
        }
    }
}

struct Seen<'d> {
    case: Case,
    errors: RefCell<Vec<Error>>,
    links: [Connection<'d>; 2],
    delayed: Delayed,
    pressure: Pressure<'d>,
    scoped: Scoped<'d>,
    failures: Gate,
}
impl<'d> Seen<'d> {
    fn new(case: Case) -> Self {
        Self {
            case,
            errors: RefCell::default(),
            links: Default::default(),
            delayed: Delayed {
                at: Cell::new(matches!(case, Case::Updates).then_some(1)),
                ..Default::default()
            },
            pressure: Pressure::default(),
            scoped: Scoped::default(),
            failures: Gate::default(),
        }
    }

    fn arm(&self, index: usize) -> Result<(), Error> {
        let link = &self.links[index];
        link.output.armed.set(true);
        link.target.get().ok_or(Error::Target(index))?.wake();
        Ok(())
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

struct App<'a, 'd> {
    seen: &'a Seen<'d>,
    budget: &'a resident::Budget<'d>,
    bodies: [Option<Body<'d>>; 2],
    pressure: Option<(
        Descriptor<'d>,
        flight::Slots<'d, Route>,
        route::Target<'d, Route>,
    )>,
}
impl<'w, 'd: 'w> handler::Application<'w, 'd, Route> for App<'_, 'd> {
    type Conn = bool;
    type Build = Infallible;
    type Wire = Wire;
    type WireFailure = Self;
    type Egress = Body<'d>;
    type EgressTag = u8;
    type EgressMode = Mode;
    type Input = receive::Scoped<true>;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<bool, Infallible> {
        Ok(false)
    }
    fn seal(self: Pin<&mut Self>) -> Pin<&mut Self> {
        for link in &self.seen.links {
            link.output.armed.set(false);
        }
        self
    }
    fn build_failed(self: Pin<&mut Self>, never: Infallible) {
        match never {}
    }
    fn accept(self: Pin<&mut Self>, _: &mut bool, conn: Ctx<'_, 'w, 'd>) -> receive::Outcome {
        let seen = self.seen;
        let index = conn.id().index().into_usize();
        let link = &seen.links[index];
        link.id.set(Some(conn.id()));
        link.target.set(Some(conn.wake_target()));
        receive::Outcome::Continue
    }
    fn is_blocked(
        self: Pin<&Self>,
        _: &bool,
        _: conn::Ref<'_, 'w, 'd, Route, Wire>,
        _: Pending,
    ) -> bool {
        self.seen.scoped.blocked.get()
    }
    fn activate(
        self: Pin<&mut Self>,
        used: &mut bool,
        mut conn: Ctx<'_, 'w, 'd>,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.get_mut();
        let index = conn.id().index().into_usize();
        let link = &this.seen.links[index];
        if !link.output.armed.get() || *used {
            return;
        }
        link.output.armed.set(false);
        if index == 1 && matches!(this.seen.case, Case::Close | Case::Full) {
            if let Some((socket, flights, target)) = &this.pressure {
                let mut admitted = 0;
                for _ in 0..513 {
                    match flights.shutdown(&mut *driver, socket, *target) {
                        Ok(flight) => {
                            drop(flight);
                            admitted += 1;
                        }
                        Err(error) => {
                            if error.cause() != SubmitCause::Full {
                                this.seen.errors.borrow_mut().push(Error::Submit(error));
                            }
                            break;
                        }
                    }
                }
                if admitted >= 513 {
                    this.seen.errors.borrow_mut().push(Error::Send);
                }
                this.seen.pressure.admitted.set(admitted);
            }
            if conn.negotiated_protocol() != Poll::Ready(None) {
                this.seen.errors.borrow_mut().push(Error::Receive);
            }
            conn.shutdown();
            *used =
                this.seen.case != Case::Close || this.seen.links[index].output.started.hits() != 0;
            this.seen.links[index].output.started.hit();
            return;
        }
        let Some(body) = this.bodies[index].take() else {
            this.seen.errors.borrow_mut().push(Error::Response(index));
            return;
        };
        let body = match body::prepare::<_, Unbounded>(body) {
            Ok(body) => body,
            Err(error) => {
                let (body, cause) = error.into_parts();
                this.bodies[index] = Some(body);
                this.seen.errors.borrow_mut().push(Error::Body(cause));
                return;
            }
        };
        let mut space = MaybeUninit::uninit();
        let value =
            slot::raw::Vacant::new(&mut space).insert((body, if index == 0 { 17 } else { 23 }));
        match conn.admit(value, driver) {
            Ok(()) => {
                *used = true;
                this.seen.links[index].output.started.hit();
                if this.seen.case != Case::Partial {
                    conn.close_after();
                }
            }
            Err(rejected) => {
                let (value, error) = rejected.into_parts();
                let (body, tag) = value.into_inner();
                if tag != if index == 0 { 17 } else { 23 } {
                    this.seen.errors.borrow_mut().push(Error::Tag);
                }
                if body.as_inner().as_ref().as_ptr() != this.seen.links[index].output.address.get()
                {
                    this.seen.errors.borrow_mut().push(Error::Response(index));
                }
                this.bodies[index] = Some(body.into_inner());
                if !matches!(error, body::Error::Deferred(Deferred::Capacity)) {
                    this.seen.errors.borrow_mut().push(Error::Admit(error));
                }
                this.seen.delayed.deferred.hit();
            }
        }
    }
    fn released(
        self: Pin<&mut Self>,
        id: conn::Id<'d, Route>,
        body: slot::Occupied<'_, Body<'d>>,
        tag: u8,
        status: handler::Disposition,
    ) {
        let index = id.index().into_usize();
        if tag != if index == 0 { 17 } else { 23 } {
            self.seen.errors.borrow_mut().push(Error::Tag);
        }
        if body.as_ref().as_ptr() != self.seen.links[index].output.address.get()
            || self.seen.links[index].output.returned.hits() != 0
        {
            self.seen.errors.borrow_mut().push(Error::Response(index));
        }
        if self.seen.case == Case::Partial && index == 0 {
            if body.len() != PARTIAL_BYTES
                || !body.as_ref().iter().all(|byte| *byte == b'x')
                || body.resident() != PARTIAL_BYTES
                || self.budget.resident() != PARTIAL_BYTES
                || !matches!(status, handler::Disposition::Closed)
            {
                self.seen.errors.borrow_mut().push(Error::Response(index));
            }
        } else if !matches!(status, handler::Disposition::Sent) {
            self.seen.errors.borrow_mut().push(Error::Response(index));
        }
        self.seen.links[index].output.returned.hit();
    }
    fn close(self: Pin<&mut Self>, _: &mut bool, id: conn::Id<'d, Route>) {
        self.seen.links[id.index().into_usize()].closed.hit();
    }

    fn retention(&self) -> limits::Budget {
        limits::Budget::new(Bound::new(4096), 0)
    }
    fn receive<'s, R: bytes::TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: Ctx<'_, 'w, 'd>,
        mut input: scoped::Input<'s, 'w, 'd, Wire>,
        _: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let seen = self.seen;
        let index = conn.id().index().into_usize();
        if conn.negotiated_protocol() != Poll::Ready(None) {
            seen.errors.borrow_mut().push(Error::Receive);
        }
        while let Some(head) = input.head() {
            let bytes = head.input();
            let bytes = bytes.as_ref();
            let staged = seen.case == Case::Scoped && bytes == FIRST;
            if staged
                || seen.case == Case::Scoped
                    && bytes == b"second tail"
                    && bytes.as_ptr() == seen.scoped.native.get()
            {
                if staged && bytes.as_ptr() == seen.scoped.native.get() {
                    seen.errors.borrow_mut().push(Error::Staging);
                }
                let mut saved = MaybeUninit::<Body<'d>>::uninit();
                if let Err(error) = hold::raw::Retain::try_retain(
                    buffer::View::new(head.input()),
                    head.budget(),
                    &mut saved,
                ) {
                    seen.errors.borrow_mut().push(Error::Retain(error));
                    return Err(head.defer());
                }
                // SAFETY: successful retention initialized this exact output once.
                let saved = unsafe { saved.assume_init() };
                if saved.as_ref().as_ptr() != bytes.as_ptr() {
                    seen.errors.borrow_mut().push(Error::Staging);
                }
                if staged {
                    *seen.scoped.retained.borrow_mut() = saved.try_owned().map(Some);
                    seen.scoped.staged.hit();
                } else {
                    *seen.scoped.previous.borrow_mut() = Some(saved);
                }
            }
            if !staged {
                if seen.case == Case::Scoped && bytes == SIBLING {
                    if seen.scoped.sibling.get().is_null() {
                        seen.scoped.sibling.set(bytes.as_ptr());
                        seen.scoped.blocked.set(true);
                        seen.links[index].input.ready.hit();
                        return Err(head.defer());
                    }
                    if bytes.as_ptr() != seen.scoped.sibling.get() {
                        seen.errors.borrow_mut().push(Error::Staging);
                    }
                    seen.scoped.replayed.hit();
                } else {
                    if seen.case == Case::Scoped {
                        if bytes != AFTER && bytes != b"second tail" && bytes != b"B" {
                            seen.errors.borrow_mut().push(Error::Receive);
                        }
                    } else if !bytes.iter().all(|byte| *byte == b'A' + index as u8) {
                        seen.errors.borrow_mut().push(Error::Receive);
                    }
                    let count = &seen.links[index].input.bytes;
                    count.set(count.get() + bytes.len());
                    seen.links[index].input.ready.hit();
                }
            }
            input = match head.finish() {
                Ok(rest) => rest,
                Err(error) => {
                    seen.errors.borrow_mut().push(Error::Cursor(error));
                    return Ok(receive::Outcome::Continue);
                }
            };
        }
        Ok(receive::Outcome::Continue)
    }
}
impl<'a, 'w, 'd: 'w> failures::Policy<'w, 'd, App<'a, 'd>, Route> for App<'a, 'd> {
    fn open_failed(app: Pin<&mut App<'a, 'd>>, error: open::Error<'w, Wire>) {
        app.seen
            .errors
            .borrow_mut()
            .push(Error::Native(native::Error::Config(error.into_cause())));
    }
    fn peer(app: Pin<&mut App<'a, 'd>>, error: socket::Error) {
        app.seen
            .errors
            .borrow_mut()
            .push(Error::Native(native::Error::Socket(error)));
    }
    fn wire_failed(
        app: Pin<&mut App<'a, 'd>>,
        _: &mut bool,
        conn: Ctx<'_, 'w, 'd>,
        error: terminal::Error<'w, Wire>,
    ) {
        if app.seen.case != Case::Failed || conn.id().index().into_usize() != 0 {
            app.seen.errors.borrow_mut().push(Error::Receive);
        }
        if conn.negotiated_protocol() != Poll::Ready(None) {
            app.seen.errors.borrow_mut().push(Error::Receive);
        }
        match error.into_parts() {
            (dope_tls::Error::Tls(rustls::Error::DecryptError), None) => {}
            (cause, closing) => {
                let mut errors = app.seen.errors.borrow_mut();
                errors.push(Error::Tls(cause));
                if let Some(cause) = closing {
                    errors.push(Error::Tls(cause));
                }
            }
        }
        app.seen.failures.hit();
    }
}
#[pin_project::pin_project]
struct Observed<'a, 'watch, 'w, 'd: 'w> {
    #[pin]
    listener: listener::Listener<
        'watch,
        'w,
        'd,
        Route,
        App<'a, 'd>,
        Bundle<Tcp, Wire, timing::Throughput>,
    >,
    seen: &'a Seen<'d>,
    pending: Option<event::Retained<'d, PhantomData<Route>>>,
}
impl<'w, 'd: 'w> executor::raw::Layout<'d> for Observed<'_, '_, 'w, 'd> {
    type Scope = PhantomData<Route>;
    type ParkPlan = ();
}
impl<'w, 'd: 'w> Observed<'_, '_, 'w, 'd> {
    fn replay(
        self: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let this = self.project();
        if let Some(done) = this.pending.take() {
            let mut space = MaybeUninit::uninit();
            let done = done.dispatch(slot::raw::Vacant::new(&mut space));
            if executor::raw::App::dispatch(this.listener, done, turn, &mut *driver).is_break() {
                this.seen.errors.borrow_mut().push(Error::Send);
            }
            this.seen.links[0].output.applied.hit();
        }
    }
}
// SAFETY: the installed listener remains pinned; only an owned completion is
// delayed. Shutdown returns it to that same listener before native retirement.
// Pressure operations use the disjoint MAX slot on this same route; App owns
// that descriptor and its flight group until this installed owner is retired.
unsafe impl<'w, 'd: 'w> executor::raw::App<'d> for Observed<'_, '_, 'w, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<Route>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.seen.delayed.release.get() {
            app.as_mut().replay(turn.reborrow(), &mut *driver);
        }
        unsafe {
            executor::raw::App::park(app.project().listener, turn, &mut *driver);
        }
    }

    fn shutdown(
        mut app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        app.as_mut().replay(turn.reborrow(), &mut *driver);
        executor::raw::App::shutdown(app.project().listener, turn, &mut *driver);
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl io::Report>,
    ) {
        executor::raw::App::finish(app.project().listener, install, finish);
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        unsafe { executor::raw::App::activate(app.project().listener, target, turn, &mut *driver) }
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if app.pending.is_some() && app.seen.delayed.release.get() {
            return ControlFlow::Break(());
        }
        executor::raw::App::progress::<STOP>(app.project_ref().listener, view, state)
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = owner.project();
        let mut sent = None;
        match done.as_ref() {
            event::Kind::Send(item) => {
                if this.seen.pressure.target.get().is_some_and(|target| {
                    target
                        .operation::<kind::Send>()
                        .matches(item.token().erase_route())
                }) {
                    this.seen.pressure.drained.hit();
                    drop(done.into_event());
                    return ControlFlow::Continue(());
                }
                let index = this.seen.links.iter().position(|link| {
                    link.id.get().is_some_and(|id| {
                        id.target()
                            .operation::<kind::Send>()
                            .matches(item.token().erase_route())
                    })
                });
                let Some(index) = index else {
                    this.seen.errors.borrow_mut().push(Error::Send);
                    return executor::raw::App::dispatch(this.listener, done, turn, &mut *driver);
                };
                if let Ok(bytes) = item.outcome() {
                    let count = &this.seen.links[index].output.count.bytes;
                    count.set(count.get() + bytes.into_raw());
                }
                this.seen.links[index].output.count.ready.hit();
                if index == 0
                    && this.seen.delayed.at.get()
                        == Some(this.seen.links[index].output.count.ready.hits())
                {
                    if this.pending.is_some() {
                        this.seen.errors.borrow_mut().push(Error::Send);
                        return executor::raw::App::dispatch(
                            this.listener,
                            done,
                            turn,
                            &mut *driver,
                        );
                    }
                    *this.pending = Some(done.retain().0);
                    this.seen.delayed.at.set(None);
                    this.seen.delayed.held.hit();
                    return ControlFlow::Continue(());
                }
                sent = Some(index);
            }
            event::Kind::RecvData(item) => {
                let bytes = item.value();
                let index = this.seen.links.iter().position(|link| {
                    link.id.get().is_some_and(|id| {
                        id.target()
                            .operation::<kind::Recv>()
                            .matches(item.token().erase_route())
                    })
                });
                let Some(index) = index else {
                    this.seen.errors.borrow_mut().push(Error::Receive);
                    return executor::raw::App::dispatch(this.listener, done, turn, &mut *driver);
                };
                let count = &this.seen.links[index].native.bytes;
                count.set(count.get() + bytes.as_slice().len());
                this.seen.scoped.native.set(bytes.as_slice().as_ptr());
                this.seen.links[index].native.ready.hit();
            }
            _ => {}
        }
        let result = executor::raw::App::dispatch(this.listener, done, turn, &mut *driver);
        if result.is_continue()
            && let Some(index) = sent
        {
            this.seen.links[index].output.applied.hit();
        }
        result
    }
}

impl Case {
    pub fn run(
        self,
        finish: impl for<'error> FnOnce(
            Result<Result<(), Error>, Cause<'error, &'error Infallible>>,
        ) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let case = self;
        let key = state::signing_key().map_err(Error::Tls)?;
        let pubkey = key.public_key();
        let net = Config::<Tcp> {
            max_connections: 2,
            per_ip: None,
            direct_flights: 0.into(),
            bind: ([127, 0, 0, 1], 0).into(),
            backlog: socket::Backlog::fixed::<2>(),
            stream: Default::default(),
            transport: Default::default(),
            egress: if case == Case::Partial {
                egress::Config::shared(egress::Credit::fixed::<1, { PARTIAL_BYTES as u32 }>())
            } else {
                egress::Config::shared(egress::Credit::fixed::<4, { PARTIAL_BYTES as u32 }>())
            },
        }
        .try_prepare()
        .map_err(Error::Config)?;
        let layout = Layout::<Route, receive::Scoped<true>>::new(net.connections());
        let config = Needs::from_tree(&layout)
            .and_then(|needs| needs.resolve::<timing::Throughput>())
            .map_err(Error::Claim)?;
        ().run(
            config
                .with_queues(state::QUEUES)
                .with_receive(settings::Receive::fixed::<8, 4096>())
                .with_domains(settings::Domain::fixed::<2>()),
            (),
            (),
            &mut (),
            |(), _, session| {
                let seen = Seen::new(case);
                let budget = session
                    .driver()
                    .storage()
                    .budget(Resident::bytes(PARTIAL_BYTES))
                    .map_err(Error::Resident)?;
                let first = if case == Case::Partial {
                    let charge = budget.try_charge(PARTIAL_BYTES).map_err(Error::Charge)?;
                    let mut body = storage::Owned::try_charge(charge).map_err(Error::Buffer)?;
                    let mut spare = body.spare();
                    spare.fill(b'x');
                    write::Commit::commit(spare);
                    storage::Shared::<resident::State<'_>>::from(body)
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
                        socket::Config::for_datagram(None),
                    )
                    .map_err(Error::Bind)?;
                    let flights = session
                        .driver()
                        .storage()
                        .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<514>()))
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
                let owner =
                    Owner::<Wire, Route>::try_new(net.connections()).map_err(Error::Resource)?;
                let mut wire = endpoint::Config::from(Arc::new(key.server().map_err(Error::Tls)?))
                    .with_send(
                        NonZero::<usize>::MIN.saturating_add(usize::from(matches!(
                            case,
                            Case::Updates | Case::Failed
                        ))),
                    );
                if case == Case::Scoped {
                    wire = wire
                        .with_staged(Staged::fixed::<0>())
                        .with_growth(NonZero::<u32>::MIN);
                }
                let Ok(endpoint) = owner.bind(wire);
                let hash = random::HashState::new(&session.driver(), listener::Domain::DEFAULT);
                let watch = listener::Watch::new();
                let prepared =
                    listener::Install::<Route, Bundle<Tcp, Wire, timing::Throughput>, _>::new(
                        net, endpoint,
                    )
                    .prepare::<_, _, _>(hash, &mut session.driver())
                    .map_err(Error::Creation)?;
                let listener = prepared
                    .build(
                        App {
                            seen: &seen,
                            budget: &budget,
                            bodies: [Some(first), Some(second)],
                            pressure,
                        },
                        &watch,
                        &mut session.driver(),
                    )
                    .map_err(Error::Creation)?;
                let mut backing = MaybeUninit::uninit();
                let mut guard = init::Guard::<_, 2>::new(&mut backing);
                let sockets = loop {
                    let vacant = match guard.next() {
                        ControlFlow::Break(full) => break full.into_array(),
                        ControlFlow::Continue(vacant) => vacant,
                    };
                    let socket = peer::Peer::at(listener.local_addr())
                        .try_read(GUARD)
                        .map_err(Error::Peer)?;
                    socket.write_wait(Some(GUARD)).map_err(Error::Peer)?;
                    socket.set_nodelay(true).map_err(Error::Peer)?;
                    guard = vacant.insert(socket);
                };
                let mut backing = MaybeUninit::uninit();
                let mut guard = init::Guard::<_, 2>::new(&mut backing);
                let mut peers = loop {
                    let vacant = match guard.next() {
                        ControlFlow::Break(full) => break full.into_array(),
                        ControlFlow::Continue(vacant) => vacant,
                    };
                    let socket = vacant.get(&sockets);
                    let tls = Peer::client(pubkey).map_err(Error::Native)?;
                    guard = vacant.insert(Peer { socket, tls });
                };
                let result = Session::run_for(
                    session,
                    Observed {
                        listener,
                        seen: &seen,
                        pending: None,
                    },
                    if case == Case::Partial {
                        Duration::ZERO
                    } else {
                        GUARD
                    },
                    |running| {
                        let accepted = TEST.try_wait(running, &seen, 2).map_err(Error::Drive)?;
                        if !seen.errors.borrow().is_empty() {
                            return Ok(());
                        }
                        if accepted != fibers::Wait::Reached {
                            return Err(Error::Drive(fibers::Run::Deadline));
                        }
                        for (index, peer) in peers.iter_mut().enumerate() {
                            let mut received = 0;
                            for _ in 0..64 {
                                native::write(&mut peer.tls, peer.socket).map_err(Error::Native)?;
                                if !peer.tls.is_handshaking() {
                                    break;
                                }
                                if seen.links[index].output.count.bytes.get() == received {
                                    let want = seen.links[index].output.count.ready.hits() + 1;
                                    if TEST
                                        .try_wait(
                                            running,
                                            &seen.links[index].output.count.ready,
                                            want,
                                        )
                                        .map_err(Error::Drive)?
                                        != fibers::Wait::Reached
                                    {
                                        return Err(Error::Drive(fibers::Run::Deadline));
                                    }
                                }
                                let ready = seen.links[index].output.count.bytes.get() - received;
                                if ready == 0 {
                                    return Err(Error::Send);
                                }
                                let mut input = vec![0; ready];
                                peer.socket.read_exact(&mut input).map_err(Error::Peer)?;
                                native::input(&mut peer.tls, &input).map_err(Error::Native)?;
                                received += ready;
                            }
                            if peer.tls.is_handshaking() {
                                return Err(Error::Native(native::Error::Handshake));
                            }
                            native::write(&mut peer.tls, peer.socket).map_err(Error::Native)?;
                            if index == 0 && case == Case::Updates {
                                for _ in 0..UPDATES {
                                    peer.tls.refresh_traffic_keys().map_err(Error::Protocol)?;
                                    peer.try_send(b"A").map_err(Error::Native)?;
                                }
                            } else {
                                let ready: &[u8] = if index == 0 && case == Case::Scoped {
                                    b"second tail"
                                } else if index == 0 {
                                    b"A"
                                } else {
                                    b"B"
                                };
                                peer.try_send(ready).map_err(Error::Native)?;
                            }
                            let expected = if index == 0 && case == Case::Updates {
                                UPDATES
                            } else if index == 0 && case == Case::Scoped {
                                b"second tail".len()
                            } else {
                                1
                            };
                            for _ in 0..expected {
                                if seen.links[index].input.bytes.get() == expected {
                                    break;
                                }
                                let want = seen.links[index].input.ready.hits() + 1;
                                if TEST
                                    .try_wait(running, &seen.links[index].input.ready, want)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                            }
                            if seen.links[index].input.bytes.get() != expected {
                                return Err(Error::Receive);
                            }
                        }
                        match case {
                            Case::Updates => {
                                if seen.delayed.held.hits() != 1
                                    || seen.links[0].output.applied.hits() != 0
                                {
                                    return Err(Error::Send);
                                }
                                let before = seen.links[0].output.count.bytes.get();
                                seen.delayed.release.set(true);
                                if TEST
                                    .try_wait(running, &seen.links[0].output.applied, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                for _ in 0..2 {
                                    if seen.links[0].output.count.bytes.get() - before == 54 {
                                        break;
                                    }
                                    let want = seen.links[0].output.count.ready.hits() + 1;
                                    if TEST
                                        .try_wait(running, &seen.links[0].output.count.ready, want)
                                        .map_err(Error::Drive)?
                                        != fibers::Wait::Reached
                                    {
                                        return Err(Error::Drive(fibers::Run::Deadline));
                                    }
                                }
                                if seen.links[0].output.count.bytes.get() - before != 54 {
                                    return Err(Error::Send);
                                }
                                if seen.links[0].input.bytes.get() != UPDATES {
                                    return Err(Error::Receive);
                                }
                                seen.arm(0)?;
                                seen.arm(1)?;
                            }
                            Case::Failed => {
                                let mut bad = peers[0].seal(b"bad").map_err(Error::Native)?;
                                *bad.last_mut().ok_or(Error::Tag)? ^= 1;
                                peers[0].socket.write_all(&bad).map_err(Error::Peer)?;
                                if TEST
                                    .try_wait(running, &seen.failures, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                seen.arm(1)?;
                            }
                            Case::Partial | Case::Released | Case::Close => {
                                let after = if case == Case::Partial { 2 } else { 1 };
                                seen.delayed
                                    .at
                                    .set(Some(seen.links[0].output.count.ready.hits() + after));
                                seen.arm(0)?;
                                if TEST
                                    .try_wait(running, &seen.delayed.held, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                if seen.links[0].output.returned.hits() != 0 {
                                    return Err(Error::Response(0));
                                }
                                if case == Case::Partial {
                                    if budget.resident() != PARTIAL_BYTES {
                                        return Err(Error::Staging);
                                    }
                                    seen.arm(1)?;
                                    if TEST
                                        .try_wait(running, &seen.delayed.deferred, 1)
                                        .map_err(Error::Drive)?
                                        != fibers::Wait::Reached
                                    {
                                        return Err(Error::Drive(fibers::Run::Deadline));
                                    }
                                    if seen.links[1].output.returned.hits() != 0 {
                                        return Err(Error::Response(1));
                                    }
                                    return Ok(());
                                }
                                let second = seen.links[1].output.count.ready.hits();
                                seen.arm(1)?;
                                if TEST
                                    .try_wait(running, &seen.links[1].output.started, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                if seen.links[1].output.count.ready.hits() != second {
                                    return Err(Error::Send);
                                }
                                if case == Case::Close {
                                    seen.arm(1)?;
                                    if TEST
                                        .try_wait(running, &seen.links[1].output.started, 2)
                                        .map_err(Error::Drive)?
                                        != fibers::Wait::Reached
                                    {
                                        return Err(Error::Drive(fibers::Run::Deadline));
                                    }
                                    if seen.links[1].output.count.ready.hits() != second {
                                        return Err(Error::Send);
                                    }
                                }
                                seen.delayed.release.set(true);
                            }
                            Case::Full => {
                                seen.arm(0)?;
                                if TEST
                                    .try_wait(running, &seen.links[0].closed, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                seen.arm(1)?;
                                if TEST
                                    .try_wait(running, &seen.links[1].output.started, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                if TEST
                                    .try_wait(
                                        running,
                                        &seen.pressure.drained,
                                        seen.pressure.admitted.get(),
                                    )
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                            }
                            Case::Scoped => {
                                let mut first = peers[0].seal(FIRST).map_err(Error::Native)?;
                                let last = first.pop().ok_or(Error::Suffix)?;
                                let prior = seen.links[0].native.bytes.get();
                                peers[0].socket.write_all(&first).map_err(Error::Peer)?;
                                for _ in 0..first.len() {
                                    if seen.links[0].native.bytes.get() - prior == first.len() {
                                        break;
                                    }
                                    let want = seen.links[0].native.ready.hits() + 1;
                                    if TEST
                                        .try_wait(running, &seen.links[0].native.ready, want)
                                        .map_err(Error::Drive)?
                                        != fibers::Wait::Reached
                                    {
                                        return Err(Error::Drive(fibers::Run::Deadline));
                                    }
                                }
                                if seen.links[0].native.bytes.get() - prior != first.len() {
                                    return Err(Error::Receive);
                                }
                                if seen.scoped.staged.hits() != 0 {
                                    return Err(Error::Staging);
                                }
                                let mut suffix = vec![last];
                                suffix.extend_from_slice(
                                    &peers[0].seal(SIBLING).map_err(Error::Native)?,
                                );
                                if suffix.len() >= FIRST.len() {
                                    return Err(Error::Suffix);
                                }
                                peers[0].socket.write_all(&suffix).map_err(Error::Peer)?;
                                if TEST
                                    .try_wait(running, &seen.scoped.staged, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                if seen.scoped.replayed.hits() != 0 {
                                    return Err(Error::Staging);
                                }
                                {
                                    let retained = seen.scoped.retained.borrow();
                                    match retained.as_ref() {
                                        Ok(Some(owner)) if owner.as_ref() == FIRST => {}
                                        Ok(_) => return Err(Error::Staging),
                                        Err(_) => return Ok(()),
                                    }
                                }
                                if let Some(previous) = seen.scoped.previous.borrow_mut().take() {
                                    if previous.as_ref() != b"second tail" {
                                        return Err(Error::Staging);
                                    }
                                    drop(previous);
                                }
                                if seen.scoped.sibling.get().is_null() {
                                    let before = seen.links[0].input.ready.hits();
                                    drop(
                                        seen.scoped
                                            .retained
                                            .borrow_mut()
                                            .as_mut()
                                            .ok()
                                            .and_then(Option::take)
                                            .ok_or(Error::Staging)?,
                                    );
                                    if TEST
                                        .try_wait(running, &seen.links[0].input.ready, before + 1)
                                        .map_err(Error::Drive)?
                                        != fibers::Wait::Reached
                                    {
                                        return Err(Error::Drive(fibers::Run::Deadline));
                                    }
                                }
                                if !seen.scoped.blocked.get() {
                                    return Err(Error::Staging);
                                }
                                seen.scoped.blocked.set(false);
                                seen.links[0].target.get().ok_or(Error::Target(0))?.wake();
                                if TEST
                                    .try_wait(running, &seen.scoped.replayed, 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                let native = seen.links[0].native.ready.hits();
                                let input = seen.links[0].input.ready.hits();
                                let retained = seen
                                    .scoped
                                    .retained
                                    .borrow_mut()
                                    .as_mut()
                                    .ok()
                                    .and_then(Option::take);
                                peers[0].try_send(AFTER).map_err(Error::Native)?;
                                if let Some(retained) = retained {
                                    if TEST
                                        .try_wait(running, &seen.links[0].native.ready, native + 1)
                                        .map_err(Error::Drive)?
                                        != fibers::Wait::Reached
                                    {
                                        return Err(Error::Drive(fibers::Run::Deadline));
                                    }
                                    if seen.links[0].input.bytes.get() != b"second tail".len() {
                                        return Err(Error::Receive);
                                    }
                                    if retained.as_ref() != FIRST {
                                        return Err(Error::Staging);
                                    }
                                    drop(retained);
                                }
                                if TEST
                                    .try_wait(running, &seen.links[0].input.ready, input + 1)
                                    .map_err(Error::Drive)?
                                    != fibers::Wait::Reached
                                {
                                    return Err(Error::Drive(fibers::Run::Deadline));
                                }
                                if seen.links[0].input.bytes.get()
                                    != b"second tail".len() + AFTER.len()
                                {
                                    return Err(Error::Receive);
                                }
                                if seen.scoped.replayed.hits() != 1 {
                                    return Err(Error::Staging);
                                }
                                seen.arm(0)?;
                                seen.arm(1)?;
                            }
                        }
                        for index in 0..2 {
                            if TEST
                                .try_wait(running, &seen.links[index].closed, 1)
                                .map_err(Error::Drive)?
                                != fibers::Wait::Reached
                            {
                                return Err(Error::Drive(fibers::Run::Deadline));
                            }
                        }
                        Ok(())
                    },
                );
                let retained = seen.scoped.retained.replace(Ok(None));
                if retained.is_err() {
                    seen.errors.borrow_mut().push(Error::Staging);
                }
                drop(retained);
                let errors = seen.errors.take();
                if !errors.is_empty() {
                    return Err(Error::Session {
                        result: Box::new(result),
                        events: errors,
                    });
                }
                let output = match result {
                    Ok(output) if case != Case::Partial => output,
                    Err(session::Error::Quiesce {
                        output,
                        drive: drive::Error::QuiescenceTimeout,
                        disarm: None,
                    }) if case == Case::Partial => output,
                    other => {
                        return Err(Error::Session {
                            result: Box::new(other),
                            events: Vec::new(),
                        });
                    }
                };
                output?;
                if case == Case::Partial {
                    if seen.links[0].output.returned.hits() != 1 {
                        return Err(Error::Response(0));
                    }
                    if seen.links[1].output.returned.hits() != 0 {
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
                        let expected: &[u8] =
                            if index == 1 && matches!(case, Case::Close | Case::Full) {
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
                        if peer.socket.read(&mut [0; 1]).map_err(Error::Peer)? != 0 {
                            return Err(Error::Receive);
                        }
                    }
                }
                if budget.resident() != 0 {
                    return Err(Error::Staging);
                }
                Ok(())
            },
            finish,
        )
    }
}
