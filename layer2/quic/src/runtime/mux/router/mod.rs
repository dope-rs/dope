use crate::{
    conn::id,
    runtime::{
        mux::{self, auth, handler},
        receive,
    },
    stream,
};
use dope::core::driver::schedule::{app, clock};
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use o3::buffer::{self, storage::provided::Mutable};
use o3::{
    alloc,
    depot::{capacity, heap, queue::links},
};
pub use state::State;
pub(crate) use state::{Binding, Epoch, Notification, Slot};
use std::{ops, pin, time};
use stream::retain;

pub(crate) mod drive;
pub(in crate::runtime::mux) mod raw;
pub(crate) mod routing;
mod state;

pub struct Set<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    root: &'a mut State<'d, A, C, DOMAIN, B>,
    now: time::Instant,
}

pub struct Selected<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    root: &'a mut State<'d, A, C, DOMAIN, B>,
    index: links::Index,
    now: time::Instant,
}

/// Capacity pressure qualified by resident transports that can release it.
pub(crate) enum Admission {
    Available,
    Retained,
    Full,
}

/// Exact failure to allocate the router's resident indices.
#[derive(Debug)]
pub enum Error {
    Entries {
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        error: alloc::Error,
    },
    Cids {
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        error: alloc::Error,
    },
    Reset {
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        error: alloc::Error,
    },
    Deadlines(heap::Error<capacity::Limit<{ mux::MAX_CONNECTIONS }>>),
}

#[pin_project::pin_project(project = Projection)]
#[doc(hidden)]
pub struct Router<
    'd,
    H,
    const DOMAIN: u8 = 0,
    B: stream::Recv = Vec<u8>,
    A: auth::Mode<'d, DOMAIN> = auth::Owned<crate::runtime::routing::Plain, id::Driver<'d>>,
> where
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
{
    pub(crate) state: State<'d, A, H::Connection, DOMAIN, B>,
    pub(in crate::runtime) server: Option<A::Server>,
    pub(in crate::runtime) retry: Option<crate::wire::packet::long::retry::Key>,
    #[pin]
    pub(crate) handler: H,
}

impl<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> Router<'d, H, DOMAIN, B, A>
{
    pub(in crate::runtime) fn opened(self: pin::Pin<&mut Self>) {
        if H::ENDPOINT {
            let endpoint = self.as_ref().domain();
            H::opened(self.handler_mut(), endpoint);
        }
    }

    pub(in crate::runtime) fn finalized(
        self: pin::Pin<&mut Self>,
        receive: Option<dope::core::io::datagram::Residency>,
    ) {
        if H::ENDPOINT {
            let endpoint = self.as_ref().domain();
            H::finalized(self.handler_mut(), endpoint, receive);
        }
    }

    pub fn output_capacity(&self) -> usize {
        self.state.outgoing.pending.capacity()
    }

    pub fn output_len(&self) -> usize {
        self.state.outgoing.pending.len()
    }

    pub fn output_bytes(&self) -> usize {
        self.state.outgoing.pending.bytes()
    }

    pub fn output_byte_limit(&self) -> usize {
        self.state.outgoing.bytes_capacity
    }

    pub fn active_conns(&self) -> usize {
        self.state.len()
    }

    pub(crate) fn admission(&self) -> Admission {
        if self.state.lifecycle.shutting_down {
            return Admission::Full;
        }
        self.state.admission()
    }

    #[doc(hidden)]
    pub const fn domain(&self) -> id::Domain<A::Identity, DOMAIN> {
        self.state.domain()
    }

    pub fn seal(self: pin::Pin<&mut Self>) {
        self.project().state.lifecycle.admission_closed = true;
    }

    pub fn is_sealed(&self) -> bool {
        self.state.lifecycle.admission_closed
    }

    pub fn has_output(&self) -> bool {
        !self.state.outgoing.pending.is_empty()
    }

    pub fn sole(&self) -> Option<id::Handle<A::Identity, DOMAIN>> {
        self.state.sole()
    }

    pub fn handler(&self) -> &H {
        &self.handler
    }

    pub fn handler_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut H> {
        self.project().handler
    }

    pub(crate) fn is_done(&self) -> bool {
        self.state.lifecycle.shutting_down
            && self.state.lifecycle.cursor == self.state.capacity()
            && self.state.outgoing.pending.is_empty()
            && self.state.outgoing.cache.recycled.is_empty()
            && self.state.outgoing.cache.gso.is_none()
    }

    pub(in crate::runtime) fn transport(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
    ) -> o3::mem::quota::Admission<bool>
    where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        if !self.as_ref().schedule(now.into_raw()).is_break() {
            return o3::mem::quota::Admission::Empty;
        }
        let Some(permit) = work.permit() else {
            return o3::mem::quota::Admission::Exhausted;
        };
        self.drive_net(permit, now);
        o3::mem::quota::Admission::Item(false)
    }

    pub(in crate::runtime) fn drive_output(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
    ) -> Result<(), crate::errors::Transmit<id::Driver<'d>, DOMAIN>>
    where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        let mut this = self.as_mut().project();
        for _ in 0..256 {
            if !this
                .state
                .drive_one(this.handler.as_mut(), now)?
                .is_driven()
            {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn drive_net<'turn>(
        self: pin::Pin<&mut Self>,
        _permit: app::Permit<'turn, 'd>,
        now: clock::Moment<'d>,
    ) where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        let mut turn = self.project();
        if let Err(error) = turn.state.drive_one(turn.handler.as_mut(), now) {
            let handle = *error.connection();
            H::transmit(turn.handler.as_mut(), error);
            turn.state
                .remove(handle, turn.handler.as_mut(), now.into_raw());
        }
    }

    /// Stops at runnable work, retaining its exact deadline for observations.
    pub(crate) fn schedule(
        &self,
        now: time::Instant,
    ) -> ops::ControlFlow<time::Instant, Option<time::Instant>> {
        let state = &self.state;
        if !state.queues[mux::NOTIFY_QUEUE].is_empty()
            || !state.queues[mux::REAP_QUEUE].is_empty()
            || (state.can_flush(self.state.outgoing.pending.bytes())
                && self.state.outgoing.pending.len() < self.state.outgoing.pending.capacity()
                && self.state.outgoing.pending.bytes() < self.state.outgoing.bytes_capacity)
        {
            return ops::ControlFlow::Break(now);
        }
        let Some(at) = state.deadline() else {
            return ops::ControlFlow::Continue(None);
        };
        if at <= now {
            ops::ControlFlow::Break(at)
        } else {
            ops::ControlFlow::Continue(Some(at))
        }
    }
}

impl<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> Router<'d, H, DOMAIN, B, A>
where
    for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
{
    pub(in crate::runtime) fn begin_shutdown(self: pin::Pin<&mut Self>) {
        self.project().state.lifecycle.shutting_down = true;
    }

    pub(in crate::runtime) fn retire_one(self: pin::Pin<&mut Self>, now: time::Instant) -> bool {
        let mut this = self.project();
        let entries = this.state.capacity();
        let index = this.state.lifecycle.cursor;
        if index < entries {
            this.state.lifecycle.cursor += 1;
            this.state.remove_at(index, this.handler.as_mut(), now);
            return true;
        }
        let outgoing = &mut this.state.outgoing;
        if outgoing.pending.next().is_some() {
            return true;
        }
        if outgoing.cache.recycled.pop().is_some() {
            return true;
        }
        outgoing.cache.gso.take().is_some()
    }

    pub(in crate::runtime) fn finish_shutdown(
        mut self: pin::Pin<&mut Self>,
        proof: &dope::core::driver::life::finish::Finish<'_, 'd, impl dope::core::io::Report>,
    ) where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    {
        self.as_mut().begin_shutdown();
        let now = proof.clock().now().into();
        while self.as_mut().retire_one(now) {}
    }
}

impl<'d, A, H, const DOMAIN: u8, B> Router<'d, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    B: receive::Input<'d>,
    for<'h, 'peer> std::pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
            id::Handle<id::Driver<'d>, DOMAIN>,
            &'peer std::net::SocketAddr,
        >,
{
    pub(in crate::runtime) fn receive<
        'turn,
        T: Mutable<'d, Account: retain::Retain<'d>> + buffer::raw::Store,
    >(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        from: std::net::SocketAddr,
        input: Packet<'turn, 'd, T>,
        keep: Retainer<'d>,
    ) {
        let len = input.len();
        let result = B::recv(self.as_mut(), from, input, keep, now.into_raw());
        let mut handler = self.handler_mut();
        if H::INGRESS {
            H::ingress(handler.as_mut(), from, len, now);
        }
        if let Err(error) = result {
            H::packet_error(handler, from, error, len);
        }
    }
}
