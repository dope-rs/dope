use o3::buffer::storage;
use dope_manifold::network::connection::egress::exec::Fallible;
use std::{cell::Cell, convert::Infallible, marker::PhantomData, pin::Pin, ptr};

use dope_core::{
    driver::{
        self,
        receive::credit,
        route::{Identity, table::conn::Capacity},
    },
    io::{recv, socket},
    random::Seed,
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::{Policy, eof, mode, reserve, scoped};
use dope_manifold::network::wire::{failure, open, terminal};
use dope_manifold::{
    app::receive::{self, limits::Budget},
    network::listener::{
        conn,
        handler::{self, failures},
    },
};
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, Progress as _},
};
use o3::buffer::bytes::TryRetain;
use o3::buffer::hold::limits;
use o3::buffer::resident;
use o3::depot::queue::tagged::entry;

use crate::common::contract::batch::Pair;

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
        assert_eq!(
            &*self.events.values().expect("receive events"),
            &[Event::Wire(ptr::from_ref(&self.source), None)]
        );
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
    Peer(socket::Error),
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

impl reserve::Completion for Transaction {
    fn complete(self) {
        match self {}
    }
}

impl<ID: Identity> reserve::Registration for Registration<'_, ID> {
    fn commit(self) {
        self.0.claim().retry();
    }
}

impl<'d, ID: Identity> reserve::Wait<'d, ID, Wire> for Wait<'_> {
    type Registration = Registration<'d, ID>;

    fn register(
        self,
        pending: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<Capacity>> {
        self.0.registered.set(self.0.registered.get() + 1);
        Ok(Registration(pending))
    }
}

impl reserve::Try<Wire> for Receive {
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = Wait<'a>
    where
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = Transaction
    where
        'd: 'w,
        'w: 'a;

    fn try_reserve<'a, 'w, 'd, ID: Identity + 'w>(
        _: &'a mut wire::Identity,
        _: Option<&'a mut ()>,
        state: &'a mut &'w State,
    ) -> reserve::Outcome<Transaction, Wait<'a>, terminal::Error<'w, Wire>>
    where
        'd: 'w,
        'w: 'a,
    {
        let state = *state;
        let first = state.reservations.replace(state.reservations.get() + 1) == 0;
        if first && state.retry {
            reserve::Outcome::Blocked(Wait(state))
        } else {
            reserve::Outcome::Failed(terminal::Error::from_cause(Cause(&state.source)))
        }
    }

    fn cancel<'w, 'd, ID: Identity + 'w>(state: &mut &'w State, _: credit::Id<'d, ID>)
    where
        'd: 'w,
    {
        state.cancelled.set(state.cancelled.get() + 1);
    }

    fn release_recv<'w, 'd, ID: Identity + 'w>(state: &mut &'w State)
    where
        'd: 'w,
    {
        state.events.record(Event::RecvCredit);
    }

    fn release_send<'w, 'd, ID: Identity + 'w>(state: &mut &'w State)
    where
        'd: 'w,
    {
        state.events.record(Event::SendCredit);
    }
}

impl Policy<Wire> for Receive {
    type Batch<'input> = Pair<&'input [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = wire::receive::Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Waiting<Self>;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = wire::receive::publication::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: Transaction,
        _: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        match txn {}
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: Transaction,
        _: recv::Lease<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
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
    type Reclaim = wire::send::reclaim::OnComplete;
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

impl<'w, 'd: 'w, ID: Identity> handler::Application<'w, 'd, ID> for App<'_, receive::Borrowed> {
    type Build = Infallible;
    type Conn = ();
    type Wire = Wire;
    type WireFailure = Failure;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Infallible) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<(), Infallible> {
        Ok(())
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        self.state.closed.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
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

impl<'w, 'd: 'w, ID: Identity> handler::Application<'w, 'd, ID> for App<'_, receive::Scoped> {
    type Build = Infallible;
    type Conn = ();
    type Wire = Wire;
    type WireFailure = Failure;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Scoped;

    fn build_failed(self: Pin<&mut Self>, cause: Infallible) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<(), Infallible> {
        Ok(())
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        self.state.closed.hit();
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: o3::buffer::bytes::TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: scoped::Input<'s, 'w, 'd, Wire>,
        _: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        self.state.events.record(Event::Chunk);
        Ok(receive::Outcome::CloseAfter)
    }
}

impl<'state, 'w, 'd: 'w, ID: Identity, I: receive::Mode<Wire>>
    failures::Policy<'w, 'd, App<'state, I>, ID> for Failure
where
    App<'state, I>: handler::Application<
            'w,
            'd,
            ID,
            Conn = (),
            Wire = Wire,
            Egress = storage::Shared<resident::State<'d>>,
            EgressTag = (),
            EgressMode = Fallible,
        >,
{
    fn open_failed(_: Pin<&mut App<'_, I>>, cause: open::Error<'w, Wire>) {
        cause.eliminate()
    }

    fn peer(app: Pin<&mut App<'state, I>>, cause: socket::Error) {
        app.state.events.record(Event::Peer(cause));
    }

    fn wire_failed<'e>(
        app: Pin<&mut App<'_, I>>,
        _: &mut (),
        _: conn::Ctx<'e, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        cause: terminal::Error<'w, Wire>,
    ) {
        let (cause, closing) = cause.into_parts();
        app.state.events.record(Event::Wire(
            ptr::from_ref(cause.0),
            closing.map(|cause| ptr::from_ref(cause.0)),
        ));
    }
}
