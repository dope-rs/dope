use o3::base::cell::region::Identity;

use std::pin;

use dope::core::{driver::result::SubmitCause, io::datagram::ReceiveError};

use crate::client;
use crate::client::life;
use crate::client::protocol;
use crate::conn::{self, id, scope, stream::Event, wire::path::local::routes};
use crate::errors;
use crate::runtime::mux::{self, router};
use dope::core::driver::schedule::clock;
use dope::manifold::network::datagram::{RejectCause, send};
use mux::handler::{self, writable};
use o3::buffer::hold::evidence;
use o3::mem;
use std::{net::SocketAddr, time};
use writable::Interest as _;

#[pin_project::pin_project]
pub struct Bridge<'d, const DOMAIN: u8, P: protocol::Protocol<'d>, B> {
    #[pin]
    protocol: P,
    lifecycle: life::Lifecycle<'d, DOMAIN, B>,
    writable: <P::Writable as writable::Interest>::State,
}

impl<'d, const DOMAIN: u8, P: protocol::Protocol<'d>, B: client::Backoff> Bridge<'d, DOMAIN, P, B> {
    pub(super) fn new(protocol: P, life: life::Lifecycle<'d, DOMAIN, B>) -> Self {
        Self {
            protocol,
            lifecycle: life,
            writable: P::Writable::EMPTY,
        }
    }

    pub(super) fn protocol(&self) -> &P {
        &self.protocol
    }

    pub(super) fn failure(&self) -> Option<protocol::Failure> {
        self.lifecycle.failure()
    }

    pub(super) fn take(self: pin::Pin<&mut Self>) -> writable::Receipt {
        P::Writable::exchange(self.project().writable, writable::Receipt::Idle)
    }

    pub(super) fn split(
        self: pin::Pin<&mut Self>,
    ) -> (pin::Pin<&mut P>, &life::Lifecycle<'d, DOMAIN, B>) {
        let this = self.project();
        (this.protocol, this.lifecycle)
    }

    pub(super) fn lifecycle(&self) -> &life::Lifecycle<'d, DOMAIN, B> {
        &self.lifecycle
    }

    pub(super) fn life_mut(self: pin::Pin<&mut Self>) -> &mut life::Lifecycle<'d, DOMAIN, B> {
        self.project().lifecycle
    }

    pub(crate) fn bind_input<'scope>(
        &self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        conn: &mut scope::Access<'scope, 'd, DOMAIN, P::Receive>,
    ) -> Result<Option<client::SlotScope<'scope>>, crate::errors::Access> {
        match self.lifecycle().bind_active(conn.brand(), handle) {
            Ok(Some(bound)) => Ok(Some(bound)),
            pending => {
                conn.idle();
                pending
            }
        }
    }

    pub(crate) fn has_input<'scope>(
        &self,
        conn: &mut scope::Access<'scope, 'd, DOMAIN, P::Receive>,
    ) -> bool {
        (P::DATAGRAMS == protocol::Datagrams::Pull && conn.has_datagram_input())
            || (P::STREAMS == protocol::Streams::Pull && conn.has_stream_event())
    }

    /// Both callback and pull delivery consume the same native event owner.
    pub(crate) fn receive_stream<'scope>(
        self: pin::Pin<&mut Self>,
        conn: &mut scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        event: Event,
    ) -> (Option<protocol::Stream<P::Receive>>, bool) {
        let id = match event {
            Event::Writable => {
                P::Writable::exchange(self.project().writable, writable::Receipt::Ready);
                return (Some(protocol::Stream::Writable), true);
            }
            Event::Reset { id, error_code } => {
                return (Some(protocol::Stream::Reset { id, error_code }), true);
            }
            Event::Stopped { id, error_code } => {
                return (Some(protocol::Stream::Stopped { id, error_code }), true);
            }
            Event::Readable { id } => id,
        };
        let Ok(stream) = conn.resolve_recv(id) else {
            return (None, true);
        };
        let data = conn.recv_buffer(stream);
        let end = conn.is_recv_eof(stream);
        if data.is_none() && !end {
            return (None, true);
        }
        (Some(protocol::Stream::Readable { id, data, end }), end)
    }

    fn drain_close(mut self: pin::Pin<&mut Self>, scope: Identity<'_>, budget: usize) -> usize {
        let mut left = budget;
        while left != 0 {
            let this = self.as_mut().project();
            let Some(slot) = this.lifecycle.settle_close(scope.reborrow()) else {
                break;
            };
            left -= 1;
            protocol::Protocol::close(this.protocol, slot);
        }
        left
    }

    pub(super) fn drain_events(mut self: pin::Pin<&mut Self>, budget: usize) -> usize {
        Identity::scope(|scope| {
            let mut left = self.as_mut().drain_close(scope.reborrow(), budget);
            while left != 0 {
                let this = self.as_mut().project();
                let Some((slot, _)) = this.lifecycle.settle_ready(scope.reborrow()) else {
                    break;
                };
                left -= 1;
                protocol::Protocol::connect(this.protocol, slot);
            }
            budget - left
        })
    }

    pub(super) fn drain_ready<A>(
        mut self: pin::Pin<&mut Self>,
        state: &mut router::State<'d, A, (), DOMAIN, P::Receive>,
        now: time::Instant,
        budget: usize,
    ) -> usize
    where
        A: mux::auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    {
        Identity::scope(|scope| {
            let mut left = self.as_mut().drain_close(scope.reborrow(), budget);
            while left != 0 {
                let this = self.as_mut().project();
                let Some((slot, handle)) = this.lifecycle.settle_ready(scope.reborrow()) else {
                    break;
                };
                left -= 1;
                protocol::Protocol::connect(this.protocol, slot);
                let index = match state.select(handle) {
                    Ok(index) => index,
                    Err(errors::Access::Closed) => continue,
                    Err(cause @ errors::Access::InvalidHandle) => {
                        this.lifecycle.fail(protocol::Failure::Access(cause));
                        break;
                    }
                };
                {
                    let storage =
                        &mut unsafe { state.table.entries.get_unchecked_mut(index.get()) }.value;
                    let slot: &mut routes::Slot<'d, (), DOMAIN, P::Receive, A::Session> =
                        unsafe { mem::raw::Storage::project_mut(storage) };
                    slot.flags.notification = routes::Notification::Ready;
                    slot.conn.mark(conn::Effects::NOTIFY);
                }
                state.table.settle(&mut state.binding, index, now, None);
            }
            budget - left
        })
    }
}

impl<'d, const DOMAIN: u8, P, B> handler::Handler<'d, DOMAIN, P::Receive, id::Driver<'d>>
    for Bridge<'d, DOMAIN, P, B>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
{
    type Connection = ();
    type Writable = P::Writable;

    const ESTABLISHED: bool = true;
    const DEFER_ESTABLISHED: bool = true;
    const DATAGRAMS: bool = true;
    const PULL_DATAGRAMS: bool = matches!(P::DATAGRAMS, protocol::Datagrams::Pull);
    const STREAMS: bool = true;
    const PULL_STREAMS: bool = matches!(P::STREAMS, protocol::Streams::Pull);
    const CLOSING: bool = true;
    const SOCKET: bool = true;

    fn create<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Option<()> {
        Some(())
    }

    fn established<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        _: clock::Moment<'d>,
    ) {
        self.project().lifecycle.establish(handle);
    }

    fn datagram<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        connection: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        data: P::Receive,
        _: clock::Moment<'d>,
    ) {
        let this = self.project();
        if let Some(bound) = this.lifecycle.bind(connection.brand(), handle) {
            protocol::Protocol::datagram(this.protocol, bound, data);
        }
    }

    fn early_stream<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: crate::conn::stream::BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        mux::Disposition::Defer
    }

    fn stream<'scope>(
        mut self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut connection: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        event: crate::conn::stream::BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        let Some(bound) = self.lifecycle().bind(connection.brand(), handle) else {
            return mux::Disposition::Accept;
        };
        let (input, accept) = self.as_mut().receive_stream(&mut connection, event.event());
        let this = self.project();
        match input {
            Some(protocol::Stream::Readable { id, data, end }) => {
                protocol::Protocol::stream(this.protocol, bound, id, data, end);
            }
            Some(protocol::Stream::Reset { id, error_code }) => {
                protocol::Protocol::stream_event(
                    this.protocol,
                    bound,
                    Event::Reset { id, error_code },
                );
            }
            Some(protocol::Stream::Stopped { id, error_code }) => {
                protocol::Protocol::stream_event(
                    this.protocol,
                    bound,
                    Event::Stopped { id, error_code },
                );
            }
            Some(protocol::Stream::Writable) | None => {}
        }
        if accept {
            mux::Disposition::Accept
        } else {
            mux::Disposition::Defer
        }
    }

    fn closing<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut connection: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) {
        let again = connection.take_final();
        let mut this = self.project();
        if let Some(bound) = this
            .lifecycle
            .reconnect(connection.brand().reborrow(), handle, again)
        {
            this.protocol.as_mut().closing(bound, connection.view());
        }
    }

    fn close(
        self: pin::Pin<&mut Self>,
        close: handler::Close<'_>,
        (): (),
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) {
        self.project()
            .lifecycle
            .close_at(close.brand(), handle, close.at());
    }

    fn packet_error(
        self: pin::Pin<&mut Self>,
        from: SocketAddr,
        error: crate::errors::Receive,
        len: usize,
    ) {
        self.project().protocol.packet_error(from, error, len);
    }

    fn transmit(self: pin::Pin<&mut Self>, error: crate::errors::Transmit<id::Driver<'d>, DOMAIN>) {
        self.project().protocol.transmit(error);
    }

    fn receive_error(
        self: pin::Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, DOMAIN>,
        error: ReceiveError,
    ) {
        let this = self.project();
        if let ReceiveError::Submit(error) = error
            && error.cause() == SubmitCause::IdentityExhausted
        {
            this.lifecycle.fail(protocol::Failure::Submit(error));
        }
        this.protocol.receive_error(endpoint, error);
    }

    fn rejected(
        self: pin::Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, DOMAIN>,
        error: RejectCause,
    ) {
        let this = self.project();
        this.lifecycle.fail(protocol::Failure::Rejected(error));
        this.protocol.rejected(endpoint, error);
    }

    fn accepted(
        self: pin::Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, DOMAIN>,
        owner: <id::Driver<'d> as id::Temporal>::Queued<DOMAIN>,
        destination: SocketAddr,
        bytes: usize,
        shape: handler::Shape,
    ) {
        self.project()
            .protocol
            .accepted(endpoint, owner, destination, bytes, shape);
    }

    fn transferred(
        self: pin::Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, DOMAIN>,
        queued: <id::Driver<'d> as id::Temporal>::Queued<DOMAIN>,
        flight: <id::Driver<'d> as id::Temporal>::Flight<DOMAIN>,
    ) {
        self.project()
            .protocol
            .transferred(endpoint, queued, flight);
    }

    fn settled_queued(
        self: pin::Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, DOMAIN>,
        owner: <id::Driver<'d> as id::Temporal>::Queued<DOMAIN>,
        destination: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        at: clock::Moment<'d>,
    ) {
        let this = self.project();
        if let send::Outcome::Submit(error) = outcome
            && error.cause() == SubmitCause::IdentityExhausted
        {
            this.lifecycle.fail(protocol::Failure::Submit(*error));
        }
        this.protocol
            .settled_queued(endpoint, owner, destination, outcome, payload, at);
    }

    fn settled_flight(
        self: pin::Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, DOMAIN>,
        owner: <id::Driver<'d> as id::Temporal>::Flight<DOMAIN>,
        destination: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        at: clock::Moment<'d>,
    ) {
        let this = self.project();
        if let send::Outcome::Submit(error) = outcome
            && error.cause() == SubmitCause::IdentityExhausted
        {
            this.lifecycle.fail(protocol::Failure::Submit(*error));
        }
        this.protocol
            .settled_flight(endpoint, owner, destination, outcome, payload, at);
    }

    fn writable(self: pin::Pin<&mut Self>) {
        P::Writable::exchange(self.project().writable, writable::Receipt::Ready);
    }

    fn has_writable(&self) -> bool {
        P::Writable::is_pending(&self.writable)
    }

    fn clear(self: pin::Pin<&mut Self>) {
        P::Writable::exchange(self.project().writable, writable::Receipt::Idle);
    }
}

impl<'d, const DOMAIN: u8, P: protocol::Protocol<'d>, B: client::Backoff>
    crate::stream::release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>
    for pin::Pin<&mut Bridge<'d, DOMAIN, P, B>>
{
    type Mode = evidence::Off;
}

impl<'peer, 'd, const DOMAIN: u8, P: protocol::Protocol<'d>, B: client::Backoff>
    crate::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, DOMAIN>, &'peer SocketAddr>
    for pin::Pin<&mut Bridge<'d, DOMAIN, P, B>>
{
    const DIAGNOSTICS: bool = true;

    fn certificate(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        from: &'peer SocketAddr,
        failure: &rustls::Error,
    ) {
        self.as_mut()
            .project()
            .protocol
            .certificate(handle, *from, failure);
    }

    fn diagnostic(
        &mut self,
        from: &'peer SocketAddr,
        len: usize,
        detail: &crate::errors::detail::Diagnostic,
    ) {
        self.as_mut()
            .project()
            .protocol
            .diagnostic(*from, detail, len);
    }
}
