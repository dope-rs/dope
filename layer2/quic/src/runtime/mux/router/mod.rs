#![allow(unsafe_code)]

use crate::runtime::mux::handler::{Observe, SocketEvent};
use crate::{
    conn::{
        self, id,
        life::{options, tls::clients},
        wire::{ingress::events, path::local::routes},
    },
    errors,
    proto::{datagram::Size, epoch},
    runtime::{
        mux::{self, app::BATCH_QUANTUM, auth, handler, output::Flight},
        receive,
        routing::{LocalRoute as _, PeerRoute, Plain},
    },
    stream::{self, release, retain},
    wire::packet::{cid, long::retry},
};
use dope::core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::finish::Finish,
        schedule::{app, clock},
    },
    io::datagram,
};
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use o3::{
    alloc,
    base::{cell::region::Identity, time::Positive},
    buffer::{self, storage::provided::Mutable},
    depot::{self, capacity, heap, queue::links},
    mem::quota,
};
use std::{net, pin, time};

mod initial;
mod opening;
mod owned;
mod phase;
mod reply;
#[deny(unsafe_code)]
pub(crate) mod routing;
mod set;
mod state;

use crate::runtime::mux::router::{phase::Phase, routing::issuer::Source as _};
pub use owned::Owned;
pub use set::Set;
pub use state::State;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Step {
    Driven,
    Idle,
}

impl Step {
    pub(in crate::runtime::mux) const fn is_driven(self) -> bool {
        matches!(self, Self::Driven)
    }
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

/// Endpoint identity, local route, and entropy auth fixed at construction.
pub(crate) struct Binding<'d, A: auth::Mode<'d, DOMAIN>, const DOMAIN: u8> {
    pub(crate) domain: id::Domain<A::Identity, DOMAIN>,
    pub(crate) route: A::LocalRoute,
    pub(crate) issuer: A::Random,
    pub(crate) opening_lifetime: Option<Positive>,
}

impl<'d, A: auth::Mode<'d, DOMAIN>, const DOMAIN: u8> Binding<'d, A, DOMAIN> {
    pub(crate) fn packet_cap(&self, options: &options::Options, out: usize) -> Option<Size> {
        let overhead = self
            .route
            .prefix()
            .map_or(0, |prefix| usize::from(prefix.extent().get()));
        Size::new(options.packet_max().min(out.checked_sub(overhead)?) as u32)
    }
    pub(crate) fn next_cid<C, B: stream::Recv>(
        &mut self,
        registry: &routes::raw::Registry<'d, A, C, DOMAIN, B>,
        excluded: Option<&[u8]>,
    ) -> Option<(cid::Id, u64)> {
        const CAPACITY: usize = conn::MAX_ACTIVE_CONNECTION_IDS + 1;
        const { assert!(mux::MAX_CONNECTIONS <= (usize::MAX - 2) / CAPACITY) };
        let mut left = registry.active as usize * CAPACITY + 1 + usize::from(excluded.is_some());
        while left != 0 {
            left -= 1;
            let value = self.issuer.cid(self.route.format())?;
            if excluded.is_some_and(|excluded| value.as_slice() == excluded) {
                continue;
            }
            let hash = registry.cids.state().hash(value.as_slice());
            if registry.find_cid(value.as_slice(), hash).is_none() {
                return Some((value, hash));
            }
        }
        None
    }
}

#[pin_project::pin_project(project = Projection)]
#[doc(hidden)]
pub struct Router<
    'd,
    H,
    const DOMAIN: u8 = 0,
    B: stream::Recv = Vec<u8>,
    A: auth::Mode<'d, DOMAIN> = auth::Owned<Plain, id::Driver<'d>>,
> where
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
{
    pub(crate) state: State<'d, A, H::Connection, DOMAIN, B>,
    pub(in crate::runtime) server: Option<A::Server>,
    pub(in crate::runtime) retry: Option<retry::Key>,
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
        let this = self.project();
        if let Some(observer) = H::observer(this.handler, handler::Interest::Endpoint) {
            observer.observe(SocketEvent::Opened(this.state.binding.domain));
        }
    }

    pub(in crate::runtime) fn finalized(
        self: pin::Pin<&mut Self>,
        receive: Option<datagram::Residency>,
    ) {
        let this = self.project();
        if let Some(observer) = H::observer(this.handler, handler::Interest::Endpoint) {
            observer.observe(SocketEvent::Finalized(this.state.binding.domain, receive));
        }
    }

    pub(in crate::runtime) fn open<'auth>(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        quota: impl auth::Admission<A::Session, Authority = &'auth clients::Authority>,
        options: &mut options::Options,
        dcid: cid::Id,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect> {
        if !PeerRoute::matches(Plain, &dcid) {
            return Err(errors::Connect::InvalidConfig);
        }
        let mux = self.project();
        let open = opening::Opening::client(mux.state, options)?;
        let (auth, tls) = quota.reserve()?;
        Identity::scope(|scope| {
            open.start(
                mux.handler,
                scope,
                peer,
                options,
                dcid,
                Plain,
                auth.try_clone()?,
                None,
                tls,
                now.into_raw(),
            )
        })
    }

    pub(in crate::runtime) fn connections(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
    ) -> Set<'_, 'd, A, H::Connection, DOMAIN, B> {
        Set::new(self.project().state, now.into_raw())
    }

    pub fn handler(&self) -> &H {
        &self.handler
    }

    pub fn handler_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut H> {
        self.project().handler
    }

    pub(crate) fn is_done(&self) -> bool {
        self.state.lifecycle.shutting_down
            && self.state.lifecycle.cursor == self.state.table.registry.entries.len()
            && self.state.outgoing.pending.is_empty()
            && self.state.outgoing.cache.recycled.is_empty()
            && self.state.outgoing.cache.gso.is_none()
    }

    pub(in crate::runtime) fn transport(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
    ) -> quota::Admission<bool>
    where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        if !self.state.schedule(now.into_raw()).is_break() {
            return quota::Admission::Empty;
        }
        let Some(_permit) = work.permit() else {
            return quota::Admission::Exhausted;
        };
        let mut turn = self.project();
        match Phase::drive(turn.state, turn.handler.as_mut(), now) {
            Ok(None) => return quota::Admission::Item(false),
            Ok(Some(Phase::Notify)) => {
                for _ in 1..usize::from(BATCH_QUANTUM.get()) {
                    if turn.state.table.registry.entries.state()[mux::NOTIFY_QUEUE].is_empty() {
                        break;
                    }
                    let Some(_permit) = work.permit() else {
                        break;
                    };
                    turn.state
                        .table
                        .notify(&mut turn.state.binding, turn.handler.as_mut(), now);
                }
            }
            Ok(Some(_)) => {}
            Err(error) => {
                let handle = *error.connection();
                if let Some(observer) =
                    H::observer(turn.handler.as_mut(), handler::Interest::Transport)
                {
                    observer.observe(SocketEvent::Transmit(error));
                }
                if let Some((index, _)) = turn.state.lookup(handle) {
                    Identity::scope_mut(&mut turn.state.table, |brand, table| {
                        table.retire(index, handle, turn.handler.as_mut(), brand, now.into_raw());
                    });
                }
            }
        }
        work.defer();
        quota::Admission::Item(false)
    }

    pub(in crate::runtime) fn try_output<'r>(
        self: pin::Pin<&'r mut Self>,
        now: clock::Moment<'d>,
    ) -> Result<&'r mut impl Iterator<Item = Flight>, errors::Transmit<id::Driver<'d>, DOMAIN>>
    where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        let mut this = self.project();
        for _ in 0..256 {
            if Phase::drive(this.state, this.handler.as_mut(), now)?.is_none() {
                break;
            }
        }
        Ok(&mut this.state.outgoing.pending)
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
    for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
{
    pub(in crate::runtime) fn shutdown(self: pin::Pin<&mut Self>) {
        self.project().state.lifecycle.shutting_down = true;
    }

    pub(in crate::runtime) fn retire(self: pin::Pin<&mut Self>, now: time::Instant) -> Step {
        let mut this = self.project();
        let entries = this.state.table.registry.entries.len();
        let index = this.state.lifecycle.cursor;
        if index < entries {
            this.state.lifecycle.cursor += 1;
            'row: {
                let raw = index;
                let domain = this.state.binding.domain;
                let table = &mut this.state.table;
                let storage = &unsafe { table.registry.entries.get_unchecked(raw) }.value;
                if storage.get().is_none() {
                    break 'row;
                }
                let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
                let handle = domain.handle(index.position(), storage.metadata().get());
                Identity::scope_mut(table, |brand, state| {
                    state.retire(index, handle, this.handler.as_mut(), brand, now);
                });
            }
            return Step::Driven;
        }
        let outgoing = &mut this.state.outgoing;
        if outgoing.pending.next().is_some() {
            return Step::Driven;
        }
        if outgoing.cache.recycled.pop().is_some() {
            return Step::Driven;
        }
        if outgoing.cache.gso.take().is_some() {
            Step::Driven
        } else {
            Step::Idle
        }
    }

    pub(in crate::runtime) fn finish(
        mut self: pin::Pin<&mut Self>,
        proof: &Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    {
        self.as_mut().shutdown();
        let now = proof.clock().now().into();
        while self.as_mut().retire(now).is_driven() {}
    }
}

impl<'d, A, H, const DOMAIN: u8, B> Router<'d, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    B: receive::Input<'d>,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, DOMAIN>, &'peer net::SocketAddr>,
{
    pub(in crate::runtime) fn receive<
        'turn,
        T: Mutable<'d, Account: retain::Retain<'d>> + buffer::raw::Store,
    >(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        from: net::SocketAddr,
        input: Packet<'turn, 'd, T>,
        keep: Retainer<'d>,
    ) {
        let len = input.len();
        if let Err(error) = B::recv(self.as_mut(), from, input, keep, now) {
            if let Some(observer) = H::observer(self.handler_mut(), handler::Interest::Transport) {
                observer.observe(SocketEvent::Packet(from, error, len));
            }
        }
    }
}

impl<'d, H, const ID: u8, M> Router<'d, H, ID, Vec<u8>, M>
where
    M: auth::Mode<'d, ID>,
    H: handler::Handler<'d, ID, Vec<u8>, M::Identity>,
    for<'h, 'peer> pin::Pin<&'h mut H>: events::Sink<id::Handle<M::Identity, ID>, &'peer net::SocketAddr>,
{
    pub(in crate::runtime) fn recv(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        addr: net::SocketAddr,
        packet: &mut [u8],
    ) -> Result<(), errors::Receive> {
        let mux = self.project();
        mux.state.recv_input(
            mux.handler,
            mux.server.as_ref(),
            mux.retry.as_ref(),
            addr,
            packet,
            (),
            now.into_raw(),
            epoch::WALL_CLOCK,
        )
    }
}
