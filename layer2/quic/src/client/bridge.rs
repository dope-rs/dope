use crate::runtime::mux::{Disposition, handler::Change};
use o3::base::cell::region::Identity;

use std::pin;

use dope::core::{driver::result::SubmitCause, io::datagram::ReceiveError};

use crate::client;
use crate::client::life;
use crate::client::protocol;
use crate::conn::{
    self, id, scope,
    stream::{BoundEvent, Event},
    wire::{ingress::events, path::local::routes},
};
use crate::errors::detail::Diagnostic;
use crate::runtime::mux::{self, auth, router};
use crate::{errors, stream::release};
use dope::core::driver::schedule::clock;
use dope::manifold::network::datagram::send;
use mux::handler::{self, Delivery, Observe, writable};
use o3::buffer::hold::evidence;
use o3::mem;
use std::{net::SocketAddr, time};
use writable::Interest as _;

#[pin_project::pin_project]
pub struct Bridge<'d, const DOMAIN: u8, P: protocol::Protocol<'d>, B> {
    #[pin]
    protocol: P,
    pub(super) table: client::raw::Store<'d, DOMAIN>,
    backoff: B,
    writable: <P::Writable as writable::Interest>::State,
}

impl<'d, const DOMAIN: u8, P: protocol::Protocol<'d>, B: client::Backoff> Bridge<'d, DOMAIN, P, B> {
    pub(super) fn new(protocol: P, table: client::raw::Store<'d, DOMAIN>, backoff: B) -> Self {
        Self {
            protocol,
            table,
            backoff,
            writable: P::Writable::EMPTY,
        }
    }

    pub(super) fn protocol(&self) -> &P {
        &self.protocol
    }

    pub(super) fn take(self: pin::Pin<&mut Self>) -> writable::Receipt {
        P::Writable::exchange(self.project().writable, writable::Receipt::Idle)
    }

    pub(super) fn split(self: pin::Pin<&mut Self>) -> (pin::Pin<&mut P>, &life::Table<'d, DOMAIN>) {
        let this = self.project();
        (this.protocol, this.table)
    }

    pub(super) fn table_mut(self: pin::Pin<&mut Self>) -> &mut client::raw::Store<'d, DOMAIN> {
        self.project().table
    }

    pub(super) fn defer(
        self: pin::Pin<&mut Self>,
        scope: Identity<'_>,
        due: life::Attempt,
        seen: time::Instant,
    ) {
        let this = self.project();
        this.table.defer(due, this.backoff, scope, seen);
    }

    pub(crate) fn bind_input<'scope>(
        &self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        conn: &mut scope::Access<'scope, 'd, DOMAIN, P::Receive>,
    ) -> Result<Option<client::SlotScope<'scope>>, crate::errors::Access> {
        match self.table.bound(conn.brand(), handle) {
            Some((slot, true)) => Ok(Some(slot)),
            pending => {
                conn.set_ready(false);
                if pending.is_some() {
                    Ok(None)
                } else {
                    Err(errors::Access::InvalidHandle)
                }
            }
        }
    }

    pub(crate) fn has_input<'scope>(
        &self,
        conn: &mut scope::Access<'scope, 'd, DOMAIN, P::Receive>,
    ) -> bool {
        (P::DATAGRAMS == Delivery::Pull && conn.packets().has_datagram())
            || (P::STREAMS == Delivery::Pull && conn.view().has_events())
    }

    /// Both callback and pull delivery consume the same native event owner.
    pub(crate) fn receive<'scope>(
        self: pin::Pin<&mut Self>,
        conn: &mut scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        event: Event,
    ) -> (Option<protocol::Stream<P::Receive>>, bool) {
        let id = match event {
            Event::Writable => {
                P::Writable::exchange(self.project().writable, writable::Receipt::Ready);
                return (Some(protocol::Stream::Writable), true);
            }
            Event::Reset {
                id,
                error_code: code,
            } => {
                return (
                    Some(protocol::Stream::Reset {
                        id,
                        error_code: code,
                    }),
                    true,
                );
            }
            Event::Stopped {
                id,
                error_code: code,
            } => {
                return (
                    Some(protocol::Stream::Stopped {
                        id,
                        error_code: code,
                    }),
                    true,
                );
            }
            Event::Readable { id } => id,
        };
        let Ok(stream) = conn.registry().resolve_recv(id) else {
            return (None, true);
        };
        let data = conn.receiver().recv(stream, ());
        let end = conn.registry().is_recv_eof(stream);
        if data.is_none() && !end {
            return (None, true);
        }
        (Some(protocol::Stream::Readable { id, data, end }), end)
    }

    fn drain_close(mut self: pin::Pin<&mut Self>, scope: Identity<'_>, budget: usize) -> usize {
        let mut left = budget;
        while left != 0 {
            let this = self.as_mut().project();
            let Some(slot) = this.table.closed(scope.reborrow()) else {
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
                let Some((slot, _)) = this.table.ready(scope.reborrow()) else {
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
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    {
        Identity::scope(|scope| {
            let mut left = self.as_mut().drain_close(scope.reborrow(), budget);
            while left != 0 {
                let this = self.as_mut().project();
                let Some((slot, handle)) = this.table.ready(scope.reborrow()) else {
                    break;
                };
                left -= 1;
                protocol::Protocol::connect(this.protocol, slot);
                let index = match state.select(handle) {
                    Ok(index) => index,
                    Err(errors::Access::Closed) => continue,
                    Err(cause @ errors::Access::InvalidHandle) => {
                        this.table.fail(protocol::Failure::Access(cause));
                        break;
                    }
                };
                {
                    let storage =
                        &mut unsafe { state.table.registry.entries.get_unchecked_mut(index.get()) }
                            .value;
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
    const DATAGRAMS: Delivery = P::DATAGRAMS;
    const STREAMS: Delivery = P::STREAMS;
    const CLOSING: bool = true;

    fn create<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut conn: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                self.project().table.establish(handle);
                return Disposition::Defer;
            }
            Change::Closing => {
                let again = conn.take_final();
                let this = self.project();
                if let Some(attempt) = this.table.reconnect(handle, again)
                    && P::CLOSING
                {
                    let brand = conn.brand();
                    let slot = client::SlotScope::new(brand.reborrow(), attempt);
                    this.protocol
                        .notice(protocol::Notice::Closing(slot, conn.view()));
                }
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn datagram<'scope>(
        self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        conn: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        data: P::Receive,
        _: clock::Moment<'d>,
    ) {
        let this = self.project();
        if let Some((bound, _)) = this.table.bound(conn.brand(), handle) {
            protocol::Protocol::datagram(this.protocol, bound, data);
        }
    }

    fn stream<'scope, const READY: bool>(
        mut self: pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut conn: scope::Access<'scope, 'd, DOMAIN, P::Receive>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        event: BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        if !READY {
            return mux::Disposition::Defer;
        }
        let Some((bound, _)) = self.table.bound(conn.brand(), handle) else {
            return mux::Disposition::Accept;
        };
        let (input, accept) = self.as_mut().receive(&mut conn, event.event());
        let this = self.project();
        match input {
            Some(protocol::Stream::Readable { id, data, end }) => {
                protocol::Protocol::stream(this.protocol, bound, id, data, end);
            }
            Some(protocol::Stream::Reset {
                id,
                error_code: code,
            }) => {
                protocol::Protocol::stream_event(
                    this.protocol,
                    bound,
                    Event::Reset {
                        id,
                        error_code: code,
                    },
                );
            }
            Some(protocol::Stream::Stopped {
                id,
                error_code: code,
            }) => {
                protocol::Protocol::stream_event(
                    this.protocol,
                    bound,
                    Event::Stopped {
                        id,
                        error_code: code,
                    },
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

    fn close(
        self: pin::Pin<&mut Self>,
        close: handler::Close<'_>,
        (): (),
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) {
        let this = self.project();
        this.table
            .retire(handle, this.backoff, close.brand(), close.at());
    }

    fn writable(
        self: pin::Pin<&mut Self>,
    ) -> Option<&mut <P::Writable as writable::Interest>::State> {
        Some(self.project().writable)
    }

    fn has_writable(&self) -> bool {
        P::Writable::is_pending(&self.writable)
    }

    fn observer(
        self: pin::Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<handler::SocketEvent<'event, id::Driver<'d>, DOMAIN>>>
    {
        matches!(
            interest,
            handler::Interest::Transport | handler::Interest::Socket
        )
        .then_some(self)
    }
}

impl<'event, 'd, const DOMAIN: u8, P, B>
    Observe<handler::SocketEvent<'event, id::Driver<'d>, DOMAIN>>
    for pin::Pin<&mut Bridge<'d, DOMAIN, P, B>>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
{
    fn observe(self, event: handler::SocketEvent<'event, id::Driver<'d>, DOMAIN>) {
        match event {
            handler::SocketEvent::Packet(from, error, len) => {
                self.project().protocol.packet_error(from, error, len);
            }
            handler::SocketEvent::Receive(_, error) => {
                let this = self.project();
                if let ReceiveError::Submit(error) = error
                    && error.cause() == SubmitCause::IdentityExhausted
                {
                    this.table.fail(protocol::Failure::Submit(error));
                }
                this.protocol
                    .notice::<DOMAIN>(protocol::Notice::Receive(error));
            }
            handler::SocketEvent::Rejected(_, error) => {
                self.project()
                    .table
                    .fail(protocol::Failure::Rejected(error));
            }
            handler::SocketEvent::Settled(endpoint, _, peer, outcome, payload, _) => {
                let this = self.project();
                if let send::Outcome::Submit(error) = outcome
                    && error.cause() == SubmitCause::IdentityExhausted
                {
                    this.table.fail(protocol::Failure::Submit(*error));
                } else if P::SEND_ERRORS
                    && let send::Outcome::Failed(error) | send::Outcome::GsoFailed(error) = outcome
                {
                    this.protocol.notice(protocol::Notice::Send {
                        endpoint,
                        peer,
                        error: *error,
                        bytes: payload.len(),
                    });
                }
            }
            _ => {}
        }
    }
}

impl<'d, const DOMAIN: u8, P: protocol::Protocol<'d>, B: client::Backoff>
    release::Sink<id::Handle<id::Driver<'d>, DOMAIN>> for pin::Pin<&mut Bridge<'d, DOMAIN, P, B>>
{
    type Mode = evidence::Off;
}

impl<'peer, 'd, const DOMAIN: u8, P: protocol::Protocol<'d>, B: client::Backoff>
    events::Certificate<id::Handle<id::Driver<'d>, DOMAIN>, &'peer SocketAddr>
    for pin::Pin<&mut Bridge<'d, DOMAIN, P, B>>
{
    fn certificate(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        from: &SocketAddr,
        failure: &rustls::Error,
    ) {
        self.as_mut()
            .project()
            .protocol
            .certificate(handle, *from, failure);
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<&'peer SocketAddr> + '_)> {
        Some(self)
    }
}

impl<'d, const DOMAIN: u8, P: protocol::Protocol<'d>, B: client::Backoff>
    events::Packet<&SocketAddr> for pin::Pin<&mut Bridge<'d, DOMAIN, P, B>>
{
    fn packet(&mut self, from: &SocketAddr, len: usize, detail: &Diagnostic) {
        self.as_mut()
            .project()
            .protocol
            .notice::<DOMAIN>(protocol::Notice::Diagnostic {
                peer: *from,
                detail,
                bytes: len,
            });
    }
}
