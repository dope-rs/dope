use dope_core::driver::receive::Target;
use dope_manifold::network::conn::pool::recv::storage;
use {
    crate::common::contract::Pair,
    dope_core::{
        dope_sys::io::socket::addr,
        driver::{
            self, Seed,
            receive::credit,
            route::{Identity, table::conn::Capacity},
        },
    },
    dope_manifold::{
        app::receive::{self, limits::Budget},
        network::{
            conn::egress::exec::Fallible,
            listener::handler::{self, events, failures},
            wire::{
                self, failure, open,
                receive::{Chunk, Policy, eof, mode, publish, reserve, scoped},
                terminal,
            },
        },
    },
    dope_test::harness::{
        observe::Trace,
        signals::{Gate, Progress as _},
    },
    o3::{
        buffer::{bytes::TryRetain, hold::limits, resident, storage::Shared},
        depot::queue::tagged::entry,
    },
    std::{cell::Cell, convert::Infallible, marker::PhantomData, pin::Pin, ptr},
};

pub struct State {
    pub(crate) source: u8,
    pub(crate) retry: bool,
    pub(crate) reservations: Cell<usize>,
    pub(crate) registered: Cell<usize>,
    pub(crate) cancelled: Cell<usize>,
    pub(crate) events: Trace<Event, 1>,
    pub(crate) closed: Gate,
}

impl State {
    pub fn new(retry: bool) -> Self {
        Self {
            source: 37,
            retry,
            reservations: Cell::new(0),
            registered: Cell::new(0),
            cancelled: Cell::new(0),
            events: Trace::new(),
            closed: Gate::new(),
        }
    }

    pub fn check(&self) {
        assert!(matches!(
            self.events.values(),
            Ok(events) if *events == [Event::Wire(ptr::from_ref(&self.source), None)]
        ));
        assert_eq!(self.reservations.get(), 1 + usize::from(self.retry));
        assert_eq!(self.registered.get(), usize::from(self.retry));
        assert_eq!(
            self.cancelled.get(),
            0,
            "retried waits are already released"
        );
        assert_eq!(self.closed.hits(), 1);
    }
}

#[derive(Debug, PartialEq)]
pub enum Event {
    RecvCredit,
    SendCredit,
    Peer(addr::Error),
    Chunk,
    Wire(*const u8, Option<*const u8>),
}

#[derive(Debug)]
pub struct Cause<'w>(pub(crate) &'w u8);

pub struct Wire;
pub struct Receive;
pub enum Transaction {}
pub struct Wait<'a>(&'a State);
pub struct Registration<'d, ID: Identity>(credit::Pending<'d, ID>);

impl<ID: Identity> reserve::Registration for Registration<'_, ID> {
    fn commit(self) {
        self.0.claim().retry();
    }
}

impl<'d, ID: Identity> reserve::Wait<'d, ID> for Wait<'_> {
    type Registration = Registration<'d, ID>;

    fn register(
        self,
        pending: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<Capacity>> {
        self.0.registered.set(self.0.registered.get() + 1);
        Ok(Registration(pending))
    }
}

impl reserve::Kind<Wire> for Receive {
    type Store<M: storage::raw::Mode> = mode::Enabled;
    type Failure<'w> = terminal::Error<'w, Wire>;
    type Block<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>
        = reserve::Waiting<Wait<'a>>
    where
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = Transaction
    where
        'd: 'w,
        'w: 'a;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>(
        _: &'a mut wire::Identity,
        _: Option<&'a mut ()>,
        state: &'a mut &'w State,
    ) -> reserve::Outcome<Transaction, reserve::Waiting<Wait<'a>>, terminal::Error<'w, Wire>>
    where
        'd: 'w,
        'w: 'a,
    {
        let state = *state;
        let first = state.reservations.replace(state.reservations.get() + 1) == 0;
        if first && state.retry {
            reserve::Outcome::Blocked(reserve::Waiting(Wait(state)))
        } else {
            reserve::Outcome::Failed(terminal::Error::from_cause(Cause(&state.source)))
        }
    }

    fn resources<'a, 'w, 'd: 'w, ID: Identity + 'w>(
        run: &'a mut &'w State,
    ) -> Option<impl reserve::Resources<'d, ID> + 'a>
    where
        Wire: 'w,
        'w: 'a,
    {
        Some(*run)
    }
}

impl<'d, ID: Identity> reserve::Resources<'d, ID> for &State {
    fn wake(self, resource: reserve::Resource) {
        self.events.record(match resource {
            reserve::Resource::Recv => Event::RecvCredit,
            reserve::Resource::Send => Event::SendCredit,
        });
    }

    fn cancel(self, _: credit::Id<'d, ID>) {
        self.cancelled.set(self.cancelled.get() + 1);
    }
}

impl Policy<Wire> for Receive {
    type Batch<'input> = Pair<&'input [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = Chunk<'w, 'd, Wire, crate::common::Open, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = Self;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: Transaction,
        _: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        match txn {}
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: Transaction,
        _: crate::common::Received<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        match txn {}
    }
}

impl failure::Errors<failure::Terminal> for Wire {
    type Error<'w> = Cause<'w>;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for &'w State {
    fn try_open(&mut self) -> Result<Option<(wire::Identity, ())>, open::Error<'w, Wire>> {
        Ok(Some((wire::Identity, ())))
    }
}

impl wire::Spec for Wire {
    type Connection<'w, ID: Identity + 'w> = wire::Identity;
    type Storage<ID: Identity> = ();
    type Binding<'w, ID: Identity + 'w> = &'w State;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = &'w State
    where
        'd: 'w;
    type SendStorage<'w> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;
    type Bootstrap = Self;
    type Receive = Receive;
}

pub struct App<'a, I> {
    state: &'a State,
    input: PhantomData<fn() -> I>,
}

impl<'a, I> App<'a, I> {
    pub fn new(state: &'a State) -> Self {
        Self {
            state,
            input: PhantomData,
        }
    }
}

pub struct Failure;

impl<'w, 'd: 'w, ID: Identity> handler::Application<'w, 'd, ID>
    for App<'_, receive::Delivery<receive::Borrowed, false, false>>
{
    type Build = Infallible;
    type Conn = ();
    type Wire = Wire;
    type Native = crate::common::Fixed;
    type WireFailure = Failure;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<(), Infallible> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        self.state.events.record(Event::Chunk);
        receive::Outcome::CloseAfter
    }
}

impl<'w, 'd: 'w, ID: Identity> handler::Application<'w, 'd, ID>
    for App<'_, receive::Delivery<receive::Scoped, false, false>>
{
    type Build = Infallible;
    type Conn = ();
    type Wire = Wire;
    type Native = crate::common::Fixed;
    type WireFailure = Failure;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Scoped, false, false>;
    type Peer = ();

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        (): (),
        _: &resident::Budget<'d, ID::Path>,
    ) -> Result<(), Infallible> {
        Ok(())
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: Option<scoped::Head<'s, 'w, 'd, Wire, ID::Path>>,
        _: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        self.state.events.record(Event::Chunk);
        Ok(receive::Outcome::CloseAfter)
    }
}

impl<'w, 'd: 'w, ID: Identity, I> events::Closing<'w, 'd, ID, Self> for App<'_, I>
where
    Self: handler::Application<'w, 'd, ID, Conn = ()>,
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing { .. } = end {
            self.state.closed.hit();
        }
    }
}

impl<'state, 'w, 'd: 'w, ID: Identity, I: receive::Mode<Wire>>
    failures::Policy<'w, 'd, App<'state, I>, ID> for Failure
where
    App<'state, I>: handler::Application<'w, 'd, ID, Conn = (), Wire = Wire>,
{
    fn open_failed(app: Pin<&mut App<'_, I>>, cause: failures::Open<'w, Wire>) {
        match cause {
            failures::Open::Wire(cause) => cause.eliminate(),
            failures::Open::Peer(cause) => app.state.events.record(Event::Peer(cause)),
        }
    }

    fn wire_failed<'e>(
        app: Pin<&mut App<'_, I>>,
        _: &mut (),
        _: crate::common::Context<'e, 'w, 'd, ID, App<'state, I>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        let (cause, closing) = cause.into_parts();
        app.state.events.record(Event::Wire(
            ptr::from_ref(cause.0),
            closing.map(|cause| ptr::from_ref(cause.0)),
        ));
    }
}
