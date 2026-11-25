use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver,
    driver::route::{Identity, KeyTag},
    io::{recv, socket},
};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt, close, conn,
    session::{
        self, Output, Retirement, Scheduling, Session, Target, app::drain::Ready, policy::end,
        turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::pool::change::opening;
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::{batch, eof};
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_test::harness::{observe::Trace, signals};
use o3::{
    base::{cell::region},
    buffer::storage::Shared,
};
use wire::receive::reserve;

use crate::common::scenario::case::PendingSession;
use crate::common::{contract::codec::Pending, manifold::client::flush};

pub mod outgoing;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    Receive,
    Close,
    Completion,
}

#[derive(Default)]
pub struct Fault;

pub struct State {
    pub(crate) failed: bool,
}

pub struct Ingress;

impl receive::Policy<Fault> for Ingress {
    type Batch<'a> = batch::One<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Borrowed;
    type Credit = Disabled;
    type Discard = Disabled;
    type Publication = receive::publication::Raw;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Fault>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Fault>,
        end: terminal::Both<'_, terminal::Error<'w, Fault>>,
    ) -> terminal::Processed<batch::Produced<'id, Self::Batch<'input>>>
    where
        Fault: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = capacity.one(&*bytes);
        let wire = txn.into_wire();
        if wire.failed {
            return end.output(output);
        }
        wire.failed = true;
        let failure = terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Receive));
        end.terminal(output, failure)
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Fault>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, terminal::Error<'w, Fault>>,
    ) -> terminal::Processed<Option<Self::Cursor<'w, 'd>>>
    where
        Fault: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(bytes.into_shared());
        let wire = txn.into_wire();
        if wire.failed {
            return end.output(output);
        }
        wire.failed = true;
        let failure = terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Receive));
        end.terminal(output, failure)
    }
}

impl eof::Eof<Fault> for Ingress {
    fn eof<'w, ID: Identity + 'w>(
        state: &mut State,
        end: terminal::Send<'_, terminal::Error<'w, Fault>>,
    ) -> terminal::Processed<()>
    where
        Fault: 'w,
    {
        state.failed = true;
        let failure = terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Receive));
        end.terminal((), failure)
    }
}

impl failure::Errors<failure::Terminal> for Fault {
    type Error<'d> = Cause;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Fault, ID> for Fault {
    fn try_open(&mut self) -> Result<Option<(State, ())>, open::Error<'w, Fault>> {
        Ok(Some((State { failed: false }, ())))
    }
}

impl wire::Spec for Fault {
    type Connection<'d, ID: Identity + 'd> = State;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Self
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Self;
    type Receive = Ingress;
    type Send = send::Direct;
}

pub struct Failure {
    pub(crate) events: Rc<Trace<Event, 4>>,
    pub(crate) conn: signals::Gate,
    pub(crate) recv_drained: Cell<bool>,
    pub(crate) closed: signals::Gate,
}

#[derive(Debug)]
pub enum Event {
    Connected { applied: Option<close::Directive> },
    Quarantined,
    Failed(Cause, Option<Cause>),
    Closed(close::Reason),
    Sent,
    Cancelled,
    Flush,
    ConnectFault(attempt::ConnectFault),
    Exhausted(opening::Exhaustion),
    Receive(dope_core::Errno),
}

impl<'d> Session<'d> for PendingSession<Failure> {
    type Codec = Pending;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Send = Shared;
    type Requests = request::Disabled;

    fn codec(&self) -> &Self::Codec {
        &Pending
    }
}

impl<'d> Output<'d> for PendingSession<Failure> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        _: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        if !context.sink.is_empty() {
            self.events.record(Event::Flush);
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.events.record(Event::Sent);
    }

    fn cancel(
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.events.record(Event::Cancelled);
    }
}

impl<'d, W> end::Sink<'d, 'd, W, KeyTag<0>, failure::Possible> for Failure
where
    W: wire::Spec<TerminalFailure = failure::Possible>
        + failure::Errors<failure::Terminal, Error<'d> = Cause>
        + 'd,
{
    fn fail(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        cause: terminal::Error<'d, W>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        let (cause, closing) = cause.into_parts();
        self.events.record(Event::Failed(cause, closing));
        self.recv_drained.set(true);
    }
}

impl<'d> session::Connected<'d> for PendingSession<Failure> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        mut context: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        let rule =
            close::Directive::permanent(close::Reason::Local(close::LocalOrigin::ApiRequest));
        context.close.request(rule);
        let applied = match context.close.status() {
            conn::CloseStatus::Open => None,
            conn::CloseStatus::Closing(_, applied) => Some(applied),
        };
        self.events.record(Event::Connected { applied });
        self.conn.hit();
    }
}

impl<'d> session::Failed<'d> for PendingSession<Failure> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: attempt::ConnectFault,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.events.record(Event::ConnectFault(error));
    }
}

impl<'d> session::Exhausted<'d> for PendingSession<Failure> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: opening::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.events.record(Event::Exhausted(error));
    }
}

impl<'d> Retirement<'d> for PendingSession<Failure> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.events.record(Event::Receive(error));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.events.record(Event::Quarantined);
    }

    fn clear_recv<'turn>(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: close::Reason,
        _: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        if self.recv_drained.get() {
            egress::Cleared::Done
        } else {
            egress::Cleared::Waiting
        }
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        self.events.record(Event::Closed(context.reason()));
        self.closed.hit();
    }
}

impl<'d> Scheduling<'d> for PendingSession<Failure> {}
impl<'d> Target<'d, KeyTag<0>, 1> for PendingSession<Failure> {}
