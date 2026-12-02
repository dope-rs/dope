use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{
        self,
        route::{Identity, KeyTag},
        schedule::{app::Work, ready},
    },
    io::recv,
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive as received,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close, conn, open as opening, session,
    },
    network::{
        connection::egress,
        wire::{
            self, failure, open,
            receive::{self, eof, mode::Disabled, reserve},
            send, terminal,
        },
    },
    service::bindings::failures::end,
};
use dope_net::tcp::Tcp;
use dope_test::harness::{observe::Trace, signals};
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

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
    type Batch<'a> = std::option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Fault, Disabled>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Borrowed;
    type Credit = Disabled;
    type Discard = Disabled;
    type Publication = receive::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Fault>>::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Fault>>,
    ) -> Self::Batch<'input>
    where
        Fault: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        let wire = txn.into_wire();
        if wire.failed {
            drop(end);
            return output;
        }
        wire.failed = true;
        let failure = terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Receive));
        end.terminal(failure);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Fault>>::Transaction<'a, 'w, 'd, ID>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Fault>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Fault: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(bytes.into_shared());
        let wire = txn.into_wire();
        if wire.failed {
            drop(end);
            return output.map(receive::Chunk::from_raw);
        }
        wire.failed = true;
        let failure = terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Receive));
        end.terminal(failure);
        output.map(receive::Chunk::from_raw)
    }
}

impl eof::Eof<Fault> for Ingress {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        state: &mut State,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Fault>>,
    ) where
        Fault: 'w,
    {
        state.failed = true;
        let failure = terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Receive));
        end.terminal(failure)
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
    type Reclaim = send::reclaim::OnComplete;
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
    Failed(Cause, Option<Cause>),
    Closed(close::Reason),
    Sent,
    Cancelled,
    Flush,
    ConnectFault(attempt::ConnectFault),
    Exhausted(opening::Exhaustion),
    Receive(dope_core::Errno),
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Failure {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        if !sink.is_empty() {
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
        payload: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.events.record(Event::Cancelled);
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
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
    }

    fn clear_recv(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        if self.recv_drained.get() {
            egress::Cleared::Done
        } else {
            egress::Cleared::Waiting
        }
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Closed(*reason));
        self.closed.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Owned<'w, 'd, W> for Failure {
    const RETENTION: received::limits::Retention = received::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: receive::Chunk<'w, 'd, W>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), received::Failure> {
        drop(chunk);
        Ok(())
    }
}

impl<'w, 'd: 'w, W> end::Sink<'w, 'd, W, KeyTag<0>, failure::Possible> for Failure
where
    W: wire::Spec<TerminalFailure = failure::Possible>
        + failure::Errors<failure::Terminal, Error<'w> = Cause>
        + 'w,
{
    fn fail(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        cause: terminal::Error<'w, W>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        let (cause, closing) = cause.into_parts();
        self.events.record(Event::Failed(cause, closing));
        self.recv_drained.set(true);
    }
}

impl<'source, 'w, 'd: 'w, W: wire::Spec + 'd>
    app::Connected<'w, 'd, W, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>> for Failure
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>>,
        _: &mut (),
        close: &conn::Closing,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, _, _, _) = activation.into_parts();
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        let rule =
            close::Directive::permanent(close::Reason::Local(close::LocalOrigin::ApiRequest));
        close.request(rule);
        let applied = match close.status() {
            conn::CloseStatus::Open => None,
            conn::CloseStatus::Closing(_, applied) => Some(applied),
        };
        self.events.record(Event::Connected { applied });
        self.conn.hit();
    }
}

impl<'source, 'w, 'd: 'w, W: wire::Spec + 'd>
    app::Failed<'w, 'd, W, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>> for Failure
{
    fn failed(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, (), ()>,
        >,
        error: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.events.record(Event::ConnectFault(error));
    }
}

impl<'source, 'w, 'd: 'w, W: wire::Spec + 'd>
    app::Exhausted<'w, 'd, W, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>> for Failure
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, (), ()>,
        >,
        error: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.events.record(Event::Exhausted(error));
    }
}
