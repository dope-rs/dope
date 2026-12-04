use crate::core::driver;
use crate::manifold::app::creation;
use crate::manifold::app::env;
use crate::manifold::client::attempt;
use crate::manifold::client::attempt::queue::mailbox;
use crate::manifold::client::attempt::queue::mailbox::Error;
use crate::manifold::client::conn;
use crate::manifold::client::conn::engine;
use crate::manifold::client::side;
use crate::manifold::timing;
use crate::net::error::read;
use crate::net::port;
use crate::net::port::active::Activation;
use crate::net::port::table::Table;
use crate::net::port::table::channel::Quiescence;
use dope::core;
use dope::core::driver::route::Identity;
use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule;
use dope::core::driver::schedule::app::Work;
use dope::core::driver::schedule::clock;
use dope::core::driver::schedule::ready;
use dope::core::executor::task::context::wake::RootWaker;
use dope::manifold::app::Maintain;
use dope::manifold::app::receive;
use dope::manifold::app::receive::limits;
use dope::manifold::client::app;
use dope::manifold::client::app::Application;
use dope::manifold::client::app::Exhausted;
use dope::manifold::client::app::Failed;
use dope::manifold::client::app::Fence;
use dope::manifold::client::app::Owned;
use dope::manifold::client::app::Requests;
use dope::manifold::client::app::SendEvents;
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::app::request;
use dope::manifold::client::app::resume;
use dope::manifold::client::close;
use dope::manifold::client::conn::open::Exhaustion;
use dope::manifold::client::conn::open::Failure;
use dope::manifold::client::session;
use dope::manifold::network::conn::egress;
use dope::manifold::network::conn::egress::metadata::Queue;
use dope::manifold::network::conn::pool::change;
use dope::manifold::network::wire;
use dope::manifold::network::wire::domain;
use dope::manifold::network::wire::failure;
use dope::manifold::network::wire::open;
use dope::manifold::network::wire::receive::Chunk;
use dope::manifold::network::wire::terminal;
use dope::manifold::service::bindings::failures;
use dope::manifold::service::bindings::failures::end;
use dope::manifold::service::bindings::failures::start;
use dope::net;
use o3::base::cell::region;
use o3::buffer::resident;
use o3::buffer::storage;
use o3::mem::slot;
use std::mem;
use std::ops::ControlFlow;
use std::task::Poll;
mod connect;
mod plan;

pub use connect::Connect;
pub use plan::Plan;

/// Failure of a connection attempt returned to its caller.
#[derive(Debug)]
pub enum ConnectError<'d, E, ID: Identity = KeyTag<0>> {
    Activation,
    Mailbox(Error<'d, ID>),
    Transport(attempt::ConnectFault),
    Open(Failure<E>),
}

impl<'d, E, ID: Identity> ConnectError<'d, E, ID> {
    /// Borrows the wire-open cause while retaining exact mailbox and transport failures.
    pub fn map_ref<'a, F>(&'a self, map: impl FnOnce(&'a E) -> F) -> ConnectError<'d, F, ID> {
        match self {
            Self::Activation => ConnectError::Activation,
            Self::Mailbox(cause) => ConnectError::Mailbox(*cause),
            Self::Transport(cause) => ConnectError::Transport(*cause),
            Self::Open(cause) => ConnectError::Open(match cause {
                Failure::IdentityExhausted => Failure::IdentityExhausted,
                Failure::Submission(cause) => Failure::Submission(*cause),
                Failure::Wire(cause) => Failure::Wire(map(cause)),
            }),
        }
    }
}

type Attempts<'w, 'd, T, W, ID> =
    mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>;

type Completion<'a, 'scope, 'w, 'd, T, W, ID> =
    attempt::Completion<'a, 'd, ID, &'scope Attempts<'w, 'd, T, W, ID>>;

pub struct Port<'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity = KeyTag<0>> {
    conns: Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, conn::Id<'d, ID>>,
    pending: Attempts<'w, 'd, T, W, ID>,
}

impl<'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity> Port<'w, 'd, T, W, ID> {
    pub fn handle(&self) -> Handle<'_, 'w, 'd, T, W, ID> {
        Handle { port: self }
    }

    pub fn machine<'scope>(
        &'scope self,
        driver: &mut driver::Local<'d>,
    ) -> Result<Machine<'scope, 'w, 'd, ID, T, W>, creation::Error>
    where
        ID: 'd,
        W: wire::Spec + 'd,
        W::Runtime<'w, 'd, ID>: Default,
    {
        self.machine_in(domain::Local::new(Default::default()), driver)
    }

    pub fn machine_in<'scope, R>(
        &'scope self,
        endpoint: R,
        driver: &mut driver::Local<'d>,
    ) -> Result<Machine<'scope, 'w, 'd, ID, T, W>, creation::Error>
    where
        ID: 'd,
        W: wire::Spec + 'd,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        engine::Machine::prepare(
            endpoint,
            (),
            failures::Root,
            self,
            &self.pending,
            side::Disabled,
            side::Capacities::standard(self.conns.capacity()),
            Default::default(),
            None,
            driver,
        )
    }

    fn reclaim(&self, outcome: Outcome<'d, ID, open::Error<'w, W>>) {
        if let Outcome::Connected(conn) = outcome {
            self.conns.channel().close(conn);
        }
    }

    fn complete(
        &self,
        key: Completion<'_, '_, 'w, 'd, T, W, ID>,
        outcome: Outcome<'d, ID, open::Error<'w, W>>,
    ) {
        match key.try_settle(outcome) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) => {}
            Err((_, outcome)) => self.reclaim(outcome),
        }
    }
}

type Machine<'scope, 'w, 'd, ID, T, W> = engine::Machine<
    'w,
    'd,
    ID,
    &'scope Port<'w, 'd, T, W, ID>,
    &'scope Attempts<'w, 'd, T, W, ID>,
    env::Bundle<T, W, timing::Balanced>,
    side::Disabled,
    failures::Root,
>;

pub struct Handle<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity = KeyTag<0>> {
    port: &'scope Port<'w, 'd, T, W, ID>,
}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Copy for Handle<'_, '_, '_, T, W, ID> {}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Clone for Handle<'_, '_, '_, T, W, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity>
    Handle<'scope, 'w, 'd, T, W, ID>
{
    pub fn connect(self, addr: T::Addr) -> Connect<'scope, 'w, 'd, T, W, ID> {
        Connect::new(self, addr)
    }
}

const _: () = assert!(
    mem::size_of::<ConnectError<'_, open::Error<'_, wire::Identity>>>()
        <= 4 * mem::size_of::<usize>()
);
const _: () = assert!(
    mem::size_of::<Outcome<'_, KeyTag<0>, open::Error<'_, wire::Identity>>>()
        == 3 * mem::size_of::<usize>()
);
pub enum Outcome<'d, ID: Identity, E> {
    Connected(conn::Id<'d, ID>),
    Activation,
    Transport(attempt::ConnectFault),
    Open(Failure<E>),
}

impl<'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    SendEvents<'d, storage::Shared<resident::State<'d>>, ID> for &mut &Port<'w, 'd, T, W, ID>
{
    fn sent(
        self,
        id: conn::Id<'d, ID>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.conns.channel().sync_send(id, pending);
    }
}

impl<T: net::Transport, W: wire::Spec, ID: Identity> app::Stop for &Port<'_, '_, T, W, ID> {
    fn stop(self) {
        self.conns.shutdown();
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    Application<'w, 'd, W, ID> for &'scope Port<'w, 'd, T, W, ID>
{
    type ConnState = ();
    type Continuation = resume::Complete;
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
        end: terminal::End,
    ) -> ControlFlow<()> {
        self.conns.channel().end(id, end);
        match end {
            terminal::End::Read => ControlFlow::Continue(()),
            terminal::End::Both => ControlFlow::Break(()),
        }
    }

    fn fence(
        &self,
        id: conn::Id<'d, ID>,
        _: &(),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Fence {
        if self.conns.channel().is_held(id) {
            Fence::Pending
        } else {
            Fence::Ready
        }
    }

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, ID>> {
        Some(self.conns.channel())
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        Some(self)
    }

    fn send_failed(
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
        error: core::Errno,
        id: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.conns
            .channel()
            .fail_edge(id, read::Edge::Transport(error));
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, ID>,
        reason: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        if let close::Reason::Receive(error) = reason {
            self.conns.channel().fail_receive(id, error);
        }
        self.conns.channel().end(id, terminal::End::Both);
        egress::Cleared::Done
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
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

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(&self.conns)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(*self)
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
    Owned<'w, 'd, W, ID> for &'scope Port<'w, 'd, T, W, ID>
{
    const RETENTION: limits::Retention = port::Plan::RETENTION;

    fn retention(&self) -> limits::Retention {
        self.conns.retention()
    }

    fn chunk(
        &mut self,
        id: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, W>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        match self.conns.channel().push(id, chunk, region) {
            port::Push::Added => Ok(()),
            _ => Err(receive::Failure::Contract),
        }
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    app::Connected<'w, 'd, W, ID, &'scope Attempts<'w, 'd, T, W, ID>>
    for &'scope Port<'w, 'd, T, W, ID>
{
    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, ID, &'scope Attempts<'w, 'd, T, W, ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, lifetime, ready) = active.into_parts();
        let conn = lifetime.connection();
        let outcome = if self.conns.activate(conn, RootWaker::from(ready)) == Activation::Rejected {
            Outcome::Activation
        } else {
            Outcome::Connected(conn)
        };
        self.complete(key, outcome);
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    Exhausted<'w, 'd, W, ID, &'scope Attempts<'w, 'd, T, W, ID>>
    for &'scope Port<'w, 'd, T, W, ID>
{
    fn exhaust(
        &mut self,
        key: Completion<'_, 'scope, 'w, 'd, T, W, ID>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.complete(key, Outcome::Open(cause.into()));
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    Failed<'w, 'd, W, ID, &'scope Attempts<'w, 'd, T, W, ID>> for &'scope Port<'w, 'd, T, W, ID>
{
    fn failed(
        &mut self,
        key: Completion<'_, 'scope, 'w, 'd, T, W, ID>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.complete(key, Outcome::Transport(cause));
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec + 'd, ID: Identity + 'd>
    Requests<'w, 'd, W, ID> for &'scope Port<'w, 'd, T, W, ID>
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
    start::Sink<'w, 'd, W, ID, failure::Possible, &'scope Attempts<'w, 'd, T, W, ID>>
    for &'scope Port<'w, 'd, T, W, ID>
where
    T: net::Transport,
    W: wire::Spec<OpenFailure = failure::Possible> + failure::Errors<failure::Open> + 'd,
    ID: Identity + 'd,
{
    fn fail(
        &self,
        key: Completion<'_, 'scope, 'w, 'd, T, W, ID>,
        cause: open::Error<'w, W>,
        _: &mut driver::Local<'d>,
    ) {
        self.complete(key, Outcome::Open(Failure::Wire(cause)));
    }
}

impl<'scope, 'w, 'd: 'w, T, W, ID> end::Sink<'w, 'd, W, ID, failure::Possible>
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
