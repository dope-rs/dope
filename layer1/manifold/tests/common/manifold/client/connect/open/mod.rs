use std::{cell::Cell, convert::Infallible, mem, rc::Rc};

use dope_core::{
    Errno,
    driver::{
        self,
        route::Identity,
        schedule::{app::Work, ready},
    },
};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, SendEvents, connect, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close,
        conn::{self, open::Exhaustion},
    },
    network::{
        conn::egress::{self, metadata::Queue},
        wire::{
            self, domain, failure, open,
            receive::{Chunk, Transparent, mode},
            send::reclaim,
        },
    },
    service::bindings::failures::start,
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, LocalGateRef};
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::{
    manifold::client::{self, Report, connect::Error},
    scenario::case::attempt::settle,
};

mod deferred;
pub use deferred::Deferred;
pub mod parked;

#[derive(Debug, Eq, PartialEq)]
pub enum Cause {
    Permanent,
}

pub struct Wire;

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
    type Reclaim = reclaim::OnComplete;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, First, ID> for Opening {
    fn try_open(&mut self) -> Result<Option<(wire::Identity, ())>, open::Error<'w, First>> {
        if mem::replace(&mut self.0, false) {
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

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for () {
    fn try_open(&mut self) -> Result<Option<(Wire, ())>, open::Error<'w, Wire>> {
        Err(open::Error::from_cause(Cause::Permanent))
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd, ID: Identity + 'w>
        = ()
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Possible;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Transparent<mode::Disabled>;
    type Reclaim = reclaim::OnComplete;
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
    type Reclaim = reclaim::OnComplete;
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

pub struct Probe<'a, S> {
    pub(crate) audit: &'a Report,
    pub(crate) gate: LocalGateRef<'a>,
    pub(crate) state: S,
}

trait State: Sized {
    type Wire: wire::Spec;
    const POLICY: close::Policy = close::Policy::Reconnect;
    const SIGNAL_EXHAUSTION: bool = false;

    fn connected(app: &Probe<'_, Self>);
    fn prepared(app: &Probe<'_, Self>);
    fn cleared(app: &Probe<'_, Self>);
    fn retired(app: &Probe<'_, Self>);

    fn received(app: &Probe<'_, Self>) {
        app.audit.faults.record(Error::Received.into());
    }
}

#[derive(Default)]
pub struct Failed {
    pub(crate) received: Cell<usize>,
    pub(crate) connected: Cell<usize>,
    pub(crate) prepared: Cell<usize>,
    pub(crate) closed: Cell<usize>,
    pub(crate) drained: Cell<usize>,
}

impl State for &Failed {
    type Wire = Wire;
    const POLICY: close::Policy = close::Policy::ImmediatePermanent;
    const SIGNAL_EXHAUSTION: bool = true;

    fn connected(app: &Probe<'_, Self>) {
        app.state.connected.set(app.state.connected.get() + 1);
    }

    fn prepared(app: &Probe<'_, Self>) {
        app.state.prepared.set(app.state.prepared.get() + 1);
    }

    fn cleared(app: &Probe<'_, Self>) {
        app.state.closed.set(app.state.closed.get() + 1);
    }

    fn retired(app: &Probe<'_, Self>) {
        app.state.drained.set(app.state.drained.get() + 1);
    }

    fn received(app: &Probe<'_, Self>) {
        app.state.received.set(app.state.received.get() + 1);
    }
}

impl<'d, ID: Identity + 'd, S: State> app::Prepare<'d, (), Shared, ID> for &Probe<'_, S> {
    fn prepare(self, _: app::Output<'_, 'd, (), Shared, ID>) {
        S::prepared(self);
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, W: wire::Spec + 'd, S: State<Wire = W>>
    app::Application<'w, 'd, W, ID> for Probe<'_, S>
{
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = connect::Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, (), Shared, ID>> {
        Some(&*self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Shared, ID>> {
        Some(self.audit.send_counts::<false>())
    }

    fn io_fail(
        &mut self,
        cause: Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(cause));
    }

    fn clear_recv(
        &self,
        _: conn::Id<'d, ID>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        S::cleared(self);
        egress::Cleared::Done
    }

    fn policy(
        &self,
        _: conn::Id<'d, ID>,
        _: &(),
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        S::POLICY
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: slot::Occupied<'_, impl AsMut<()>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        S::retired(self);
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, W: wire::Spec + 'd, S: State<Wire = W>>
    app::Owned<'w, 'd, W, ID> for Probe<'_, S>
{
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, W>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        S::received(self);
        drop(chunk);
        Ok(())
    }
}

type Source<'a, 'd, ID> = &'a mailbox::Domain<'d, Tcp, (), (), ID>;

impl<'w, 'd: 'w, ID: Identity + 'd, W: wire::Spec + 'd, S: State<Wire = W>>
    app::Connected<'w, 'd, W, ID, Source<'_, 'd, ID>> for Probe<'_, S>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, ID, Source<'_, 'd, ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, _, _) = opened.into_parts();
        settle(key, &self.audit.faults);
        S::connected(self);
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, W: wire::Spec + 'd, S: State<Wire = W>>
    app::Exhausted<'w, 'd, W, ID, Source<'_, 'd, ID>> for Probe<'_, S>
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, Source<'_, 'd, ID>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        settle(key, &self.audit.faults);
        self.audit.faults.record(client::Error::Open(cause));
        if S::SIGNAL_EXHAUSTION {
            self.gate.hit();
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, W: wire::Spec + 'd, S: State<Wire = W>>
    app::Failed<'w, 'd, W, ID, Source<'_, 'd, ID>> for Probe<'_, S>
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, Source<'_, 'd, ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        settle(key, &self.audit.faults);
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, ID: Identity> start::Sink<'w, 'd, Wire, ID, failure::Possible, Source<'_, 'd, ID>>
    for Probe<'_, &Failed>
{
    fn fail(
        &self,
        key: attempt::Completion<'_, 'd, ID, Source<'_, 'd, ID>>,
        _: open::Error<'w, Wire>,
        _: &mut driver::Local<'d>,
    ) {
        settle(key, &self.audit.faults);
        self.gate.hit();
    }
}
