use o3::buffer::storage;
use std::{ops::ControlFlow, task::Poll};

use dope::{
    core::{
        driver::{
            self,
            route::Identity,
            schedule::{self, clock},
        },
        executor::task::context::wake::RootWaker,
    },
    manifold::{
        app::receive::{self as input, limits},
        client::{
            app::{self, connect::Full, failure::Observed, request, resume},
            attempt::{self, queue::mailbox},
            close, conn, open as opening, session,
        },
        network::{
            connection::egress,
            wire::{self, failure, open, receive, terminal},
        },
        service::bindings::failures,
    },
    net,
};
use o3::{base::cell::region, buffer::resident, mem::slot};

use crate::net::{
    client::Port,
    error::read,
    port::{self, table::channel::Quiescence},
};

pub enum Outcome<'d, ID: Identity, E> {
    Connected(conn::Id<'d, ID>),
    Activation,
    Transport(attempt::ConnectFault),
    Open(opening::Failure<E>),
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    app::Application<'w, 'd, W, ID> for &'scope Port<'w, 'd, T, W, ID>
{
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = storage::Shared<resident::State<'d>>;
    type Requests = request::Enabled;

    fn quiesce(&self, id: conn::Id<'d, ID>, _: &mut driver::Local<'d>) -> Poll<()> {
        self.conns.channel().sync_send(id, egress::Pending::Absent);
        match self.conns.channel().quiescence(id) {
            Quiescence::Ready => Poll::Ready(()),
            Quiescence::Pending => Poll::Pending,
        }
    }

    fn eof(
        &mut self,
        id: conn::Id<'d, ID>,
        _: &mut (),
        _: &conn::Closing,
        end: input::End,
    ) -> bool {
        self.conns.channel().end(id, end);
        matches!(end, input::End::Read)
    }

    fn fence(
        &self,
        id: conn::Id<'d, ID>,
        _: &(),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if self.conns.channel().is_held(id) {
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn flush(
        &mut self,
        id: conn::Id<'d, ID>,
        _: &mut (),
        _: &conn::Closing,
        _: schedule::ready::Target<'d>,
        out: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, ID>,
    ) {
        self.conns.channel().sync_send(id, out.pending());
    }

    fn sent(
        &mut self,
        id: conn::Id<'d, ID>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.conns.channel().sync_send(id, pending);
    }

    fn cancel(
        &mut self,
        payload: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
    }

    fn transmit_failed(
        &self,
        id: conn::Id<'d, ID>,
        failure: conn::Transmit,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        self.conns
            .channel()
            .fail_edge(id, read::Edge::Transmit((&failure).into()));
        Some(failure)
    }

    fn io_fail(
        &mut self,
        error: dope::core::Errno,
        id: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.conns
            .channel()
            .fail_edge(id, read::Edge::Transport(error));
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
        id: conn::Id<'d, ID>,
        reason: close::Reason,
        _: schedule::app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        if let close::Reason::Receive(error) = reason {
            self.conns.channel().fail_receive(id, error);
        }
        self.conns.channel().end(id, input::End::Both);
        egress::Cleared::Done
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        _: &mut (),
        _: &close::Reason,
        transmit: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let id = proof.connection();
        if let Some(cause) = transmit.as_ref() {
            self.conns
                .channel()
                .fail_edge(id, read::Edge::Transmit(cause.into()));
        }
        self.conns.channel().closed(id);
    }

    fn park(
        &mut self,
        work: schedule::app::Work<'_, 'd>,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.conns.pre_park(work, &mut regions.0);
    }

    fn shutdown(&mut self) {
        self.conns.shutdown();
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        self.conns.progress()
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    app::Owned<'w, 'd, W, ID> for &'scope Port<'w, 'd, T, W, ID>
{
    const RETENTION: limits::Retention = port::Plan::RETENTION;

    fn retention(&self) -> limits::Retention {
        self.conns.retention()
    }

    fn chunk(
        &mut self,
        id: conn::Id<'d, ID>,
        chunk: receive::Chunk<'w, 'd, W>,
        _: (),
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), input::Failure> {
        match self.conns.channel().push(id, chunk, region) {
            port::Push::Added => Ok(()),
            _ => Err(input::Failure::Contract),
        }
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    app::Connected<
        'w,
        'd,
        W,
        ID,
        &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
    > for &'scope Port<'w, 'd, T, W, ID>
{
    fn connect(
        &mut self,
        activation: conn::Activation<
            '_,
            'd,
            ID,
            &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
        >,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, lifetime, ready) = activation.into_parts();
        self.connected(key, lifetime.connection(), RootWaker::from(ready));
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    app::Exhausted<
        'w,
        'd,
        W,
        ID,
        &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
    > for &'scope Port<'w, 'd, T, W, ID>
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<
            '_,
            'd,
            ID,
            &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
        >,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.complete(key, Outcome::Open(cause.into()));
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    app::Failed<
        'w,
        'd,
        W,
        ID,
        &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
    > for &'scope Port<'w, 'd, T, W, ID>
{
    fn failed(
        &mut self,
        key: attempt::Completion<
            '_,
            'd,
            ID,
            &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
        >,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.complete(key, Outcome::Transport(cause));
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    app::Requests<'w, 'd, W, ID> for &'scope Port<'w, 'd, T, W, ID>
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, ID, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.conns.drain(requests.connection(), requests);
    }
}

impl<'scope, 'w, 'd: 'w, T, W, ID>
    failures::start::Sink<
        'w,
        'd,
        W,
        ID,
        failure::Possible,
        &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
    > for &'scope Port<'w, 'd, T, W, ID>
where
    T: net::Transport,
    W: wire::Spec<OpenFailure = failure::Possible> + failure::Errors<failure::Open> + 'd,
    ID: Identity + 'd,
{
    fn fail(
        &self,
        key: attempt::Completion<
            '_,
            'd,
            ID,
            &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
        >,
        cause: open::Error<'w, W>,
        _: &mut driver::Local<'d>,
    ) {
        self.complete(key, Outcome::Open(opening::Failure::Wire(cause)));
    }
}

impl<'scope, 'w, 'd: 'w, T, W, ID> failures::end::Sink<'w, 'd, W, ID, failure::Possible>
    for &'scope Port<'w, 'd, T, W, ID>
where
    T: net::Transport,
    W: wire::Spec<TerminalFailure = failure::Possible> + failure::Errors<failure::Terminal> + 'd,
    ID: Identity + 'd,
{
    fn fail(
        &self,
        id: conn::Id<'d, ID>,
        cause: terminal::Error<'w, W>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        self.conns.channel().fail_edge(id, read::Edge::Wire(cause));
    }
}
