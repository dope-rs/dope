use dope_core::driver::route::Identity;

use dope_manifold::network::wire::receive::{Transparent, mode};
use dope_manifold::network::wire::{domain, failure, open, send::reclaim};

use crate::common::{contract::Report, manifold::client::error};

pub mod deferred;
pub mod parked;

use std::{cell::Cell, convert::Infallible, rc::Rc};

use dope_core::{
    driver::{
        self,
        schedule::{app::Work, ready},
    },
};
use dope_manifold::client::open as opening;
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire;
use dope_manifold::service::bindings::failures::start;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, Application, connect, request, resume},
        attempt::{self, queue::mailbox},
        close, conn,
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::Gate;
use o3::{base::cell::region, buffer::storage::Shared};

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

#[derive(Default)]
pub(crate) struct Counts {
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

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, Wire, ID> for Failed {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = connect::Full;
    type Failure = app::failure::Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: dope_manifold::client::session::Input,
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

    fn cancel(
        &mut self,
        _: o3::mem::slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(cause));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn clear_recv(
        &self,
        _: conn::Id<'d, ID>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.counts.closed.set(self.counts.closed.get() + 1);
        egress::Cleared::Done
    }

    fn policy(
        &self,
        _: conn::Id<'d, ID>,
        _: &(),
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        close::Policy::ImmediatePermanent
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.counts.drained.set(self.counts.drained.get() + 1);
    }
}

impl<'w, 'd: 'w, ID: Identity> app::Owned<'w, 'd, Wire, ID> for Failed {
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: wire::receive::Chunk<'w, 'd, Wire>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.counts.received.set(self.counts.received.get() + 1);
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Connected<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Failed
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, _, _, _) = activation.into_parts();
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.counts.connected.set(self.counts.connected.get() + 1);
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Exhausted<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Failed
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.check(cause.into());
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Failed<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Failed
{
    fn failed(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    start::Sink<'w, 'd, Wire, ID, failure::Possible, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Failed
{
    fn fail(
        &self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: open::Error<'w, Wire>,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.check(opening::Failure::Wire(cause));
    }
}
