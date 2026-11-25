use dope_core::driver::route::Identity;
use dope_manifold::client::app::resume;
use dope_manifold::network::wire::{domain, failure, open, send};
use dope_manifold::network::wire::receive::{Transparent, mode};

use crate::common::{contract::Report, manifold::client::error};

pub mod deferred;
pub mod parked;

use std::{cell::Cell, convert::Infallible, rc::Rc};

use dope_core::{
    driver,
    io::socket,
};
use dope_manifold::{
    app::receive,
    client::{
        app::{
            self, Application, ChunkOutcome, admit::Automatic, connect::Full, defer::Controlled,
            failure::Observed, request,
        },
        attempt, close, conn,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::pool::change::opening;
use dope_manifold::network::wire;
use dope_manifold::network::wire::terminal;
use dope_test::harness::signals::Gate;
use o3::{
    base::cell::region,
    buffer::{bytes::TryRetain, storage::Shared},
    depot::arena::slab::key,
    mem::rc,
};

#[derive(Debug, Eq, PartialEq)]
pub enum Cause {
    Permanent,
}

pub struct Wire;

pub struct Runtime<'w>(pub(crate) Option<&'w mut dyn FnMut() -> bool>);

pub struct First;

pub struct Opening(pub(crate) bool);

impl failure::Errors<failure::Open> for First {
    type Error<'d> = Cause;
}

impl wire::Spec for First {
    type Connection<'d, ID: Identity + 'd> = wire::Identity;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Opening
    where
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Possible;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = Transparent;
    type Send = send::Direct;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, First, ID> for Opening {
    fn try_open(&mut self) -> Result<Option<(wire::Identity, ())>, open::Error<'w, First>> {
        if std::mem::replace(&mut self.0, false) {
            Ok(Some((wire::Identity, ())))
        } else {
            Err(open::Error::from_cause(Cause::Permanent))
        }
    }

    fn retry(&mut self, _: wire::Identity, (): ()) {
        self.0 = true;
    }
}

impl failure::Errors<failure::Open> for Wire {
    type Error<'d>
        = Cause
    where
        Self: 'd;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Runtime<'w> {
    fn try_open(&mut self) -> Result<Option<(Wire, ())>, open::Error<'w, Wire>> {
        if let Some(replace) = &mut self.0 {
            if replace() {
                return Ok(None);
            }
            return Ok(Some((Wire, ())));
        }
        Err(open::Error::from_cause(Cause::Permanent))
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Runtime<'d>;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Runtime<'w>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Possible;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Transparent<mode::Disabled>;
    type Send = send::Direct;
}

pub(crate) struct Delay {
    pub(crate) first: Cell<bool>,
    pub(crate) blocked: Cell<bool>,
    pub(crate) opens: Cell<usize>,
    pub(crate) gate: Gate,
}

#[derive(Clone)]
pub struct DeferredWire {
    pub(crate) state: Rc<Delay>,
}

impl DeferredWire {
    pub fn opens(&self) -> usize {
        self.state.opens.get()
    }
}

impl Default for DeferredWire {
    fn default() -> Self {
        Self {
            state: Rc::new(Delay {
                first: Cell::new(true),
                blocked: Cell::new(false),
                opens: Cell::new(0),
                gate: Gate::new(),
            }),
        }
    }
}

impl wire::Spec for DeferredWire {
    type Connection<'d, ID: Identity + 'd> = wire::Identity;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Self;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Self
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Transparent;
    type Send = send::Direct;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, DeferredWire, ID> for DeferredWire {
    fn try_open(&mut self) -> Result<Option<(wire::Identity, ())>, open::Error<'w, DeferredWire>> {
        self.state.opens.set(self.state.opens.get() + 1);
        if self.state.blocked.get() {
            return Ok(None);
        }
        if self.state.first.replace(false) {
            self.state.gate.hit();
            return Ok(None);
        }
        Ok(Some((wire::Identity, ())))
    }
}

impl<ID: Identity> domain::Plan<DeferredWire, ID> for DeferredWire {
    type Error = Infallible;

    fn bind<'d>(self, _: &'d ()) -> Result<Self, Self::Error>
    where
        DeferredWire: 'd,
        ID: 'd,
    {
        Ok(self)
    }
}

pub struct State;

#[derive(Default)]
pub(crate) struct Counts {
    pub(crate) failed: Cell<Option<(u32, key::Generation)>>,
    pub(crate) received: Cell<usize>,
    pub(crate) connected: Cell<usize>,
    pub(crate) prepared: Cell<usize>,
    pub(crate) closed: Cell<usize>,
    pub(crate) drained: Cell<usize>,
}

pub struct Failed {
    pub(crate) audit: Rc<Report<error::Error, 16>>,
    pub(crate) counts: Rc<Counts>,
    pub(crate) gate: Gate,
}

impl Failed {
    fn check(&self, cause: opening::Failure<open::Error<'_, Wire>>) {
        let error = cause
            .into_wire()
            .expect("wire failure test must not exhaust connection identities");
        assert_eq!(error.cause(), &Cause::Permanent);
        self.gate.hit();
    }
}

impl<'d, ID: Identity> Application<'d, ID> for Failed {
    type Conn = State;
    type Connect = Full;
    type Deferred = Controlled;
    type Failure = Observed;
    type Wire = Wire;
    type Send = Shared;
    type Input = receive::Borrowed;
    type Requests = request::Disabled;

    fn try_conn(&self) -> Result<Self::Conn, rc::Error> {
        Ok(State)
    }
}

impl<'d, ID: Identity> app::Receive<'d, ID> for Failed {
    type Continuation = resume::Complete;

    fn quiesce<'a>(
        &self,
        barrier: app::Barrier<'a, 'd, ID>,
        _: &mut driver::Context<'_, 'd>,
    ) -> app::Drain<'a, 'd, ID> {
        barrier.ready()
    }
}

impl<'d, ID: Identity> app::Borrowed<'d, ID> for Failed {
    fn chunk<O, R: TryRetain>(
        &mut self,
        _: conn::Ctx<'_, 'd, ID, Wire, State, O>,
        _: egress::Queue<'_, 'd, Shared>,
        _: R,
        _: &mut driver::Context<'_, 'd>,
    ) -> ChunkOutcome {
        self.counts.received.set(self.counts.received.get() + 1);
        ChunkOutcome::ok()
    }
}

impl<'d, ID: Identity> app::Connected<'d, ID> for Failed {
    type Activation = Automatic;

    fn connected<O>(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        _: socket::Addr,
        _: conn::Established<'_, 'd, ID, Wire, State, O>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.counts.connected.set(self.counts.connected.get() + 1);
    }
}

impl<'d, ID: Identity> app::Exhausted<'d, ID> for Failed {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: opening::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.check(cause.into());
    }
}

impl<'d, ID: Identity> app::Failed<'d, ID> for Failed {
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, ID>,
        error: attempt::ConnectFault,
        _: &mut driver::Context<'_, 'd>,
    ) {
        let id = key.id();
        self.counts
            .failed
            .set(Some((id.index().get(), id.generation())));
        self.audit.faults.record(error::Error::Connect(error));
    }
}

impl<'w, 'd: 'w, ID: Identity> app::Opened<'w, 'd, ID> for Failed {
    fn open(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Error<'w, Wire>,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.check(opening::Failure::Wire(cause));
    }
}

impl<'w, 'd: 'w, ID: Identity> app::Lifecycle<'w, 'd, ID> for Failed {
    fn prepare<O>(
        &mut self,
        _: conn::Ctx<'_, 'd, ID, Wire, State, O>,
        _: bool,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Context<'_, 'd>,
        _: &Wire,
    ) {
        self.counts.prepared.set(self.counts.prepared.get() + 1);
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }

    fn cancel(&mut self, _: o3::mem::slot::Occupied<'_, Shared>, _: &mut region::Token<region::Identity<'d, 1>>) {
        self.audit.cancelled();
    }

    fn wire_fail<O>(
        &mut self,
        _: conn::Io<'_, 'd, ID, Wire, State, O>,
        _: egress::Queue<'_, 'd, Shared>,
        error: terminal::Error<'w, Wire>,
        _: &mut driver::Context<'_, 'd>,
    ) {
        error.eliminate()
    }

    fn io_fail<O>(
        &mut self,
        _: conn::Io<'_, 'd, ID, Wire, State, O>,
        _: egress::Queue<'_, 'd, Shared>,
        error: dope_core::Errno,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
    }

    fn close(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut Self::Conn,
        _: conn::Retire<'_, 'd, ID>,
        _: dope_core::driver::schedule::app::Work<'_, 'd>,
        _: dope_core::driver::schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        reason: close::Reason,
        _: &mut driver::Context<'_, 'd>,
    ) -> app::CloseOutcome {
        self.counts.closed.set(self.counts.closed.get() + 1);
        app::CloseOutcome::Complete(close::Directive::cut_final(reason))
    }

    fn drained(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: &mut State,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.counts.drained.set(self.counts.drained.get() + 1);
    }
}

impl<'d, ID: Identity> app::Scheduling<'d, ID> for Failed {}
