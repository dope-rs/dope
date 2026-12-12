use crate::runtime::mux::handler::{Observe, SocketEvent};
use crate::{
    conn::{
        self, id,
        life::{Reconnect, options, tls::clients},
        wire::path::local::routes,
    },
    errors,
    proto::datagram::Size,
    runtime::{
        mux::{self, app::BATCH_QUANTUM, auth, handler, output::Flight},
        routing::{Count, LocalRoute as _, PeerRoute, Plain, Shard, Spread},
    },
    stream::{self, release},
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
use o3::{
    alloc,
    base::{cell::region, time::Positive},
    depot::{capacity, heap},
    mem::quota,
};
use std::{net, ops::Deref, pin, time};

pub(in crate::runtime) mod ingress;
mod opening;
pub(crate) use opening::Opening;
mod owned;
#[deny(unsafe_code)]
pub(crate) mod routing;
#[allow(unsafe_code)]
mod sealed;

use crate::runtime::mux::router::{routing::issuer::Source as _, sealed::phase::Phase};
pub use owned::Owned;
pub(in crate::runtime) use sealed::reply::Queued;
pub use sealed::{set::Set, state::State};

pub(in crate::runtime) enum Gate {
    Open,
    Token(retry::Key),
    Spread(retry::Key, Box<Spread>, (Count, Shard)),
}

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
        Size::new(options.packet_max().min(out.checked_sub(overhead)?) as u64)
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
    pub(in crate::runtime) retry: Gate,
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
        let open = Opening::preflight(mux.state, options, now.into_raw())?;
        let (auth, tls) = quota.reserve()?;
        let conn = open
            .request(dcid, options)
            .try_direct(auth.try_clone()?, Plain, None)?;
        routes::Table::install(open, mux.handler, conn, tls, peer.into(), None)
    }

    pub(crate) fn route_in<R, Q>(
        self: pin::Pin<&mut Self>,
        peer: net::SocketAddr,
        quota: Q,
        options: &mut options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        R: PeerRoute,
        Q: auth::Admission<A::Session, Authority: Deref<Target = clients::Authority>>,
    {
        let this = self.project();
        let (open, client) = Opening::client(this.state, options, route, now)?;
        let (auth, tls) = quota.reserve()?;
        let conn = client.try_direct(auth.try_clone()?, route, None)?;
        routes::Table::install(open, this.handler, conn, tls, peer.into(), None)
    }

    pub(crate) fn reconnect_in<R, Q>(
        self: pin::Pin<&mut Self>,
        quota: Q,
        options: &mut options::Options,
        again: Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Reconnect>
    where
        R: PeerRoute,
        Q: auth::Admission<A::Session>,
    {
        if !quota.matches(again.auth()) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::AuthorityMismatch,
                again,
            ));
        }
        if !again.matches_path(route) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::InvalidConfig,
                again,
            ));
        }
        let tls = match quota.reserve() {
            Ok((_, tls)) => tls,
            Err(error) => return Err(errors::Reconnect::retained(error, again)),
        };
        let this = self.project();
        let (open, client) = match Opening::client(this.state, options, route, now) {
            Ok(admitted) => admitted,
            Err(error) => return Err(errors::Reconnect::retained(error, again)),
        };
        let peer = again.peer();
        let (token, auth) = again.into_parts();
        let conn = client
            .try_direct(auth, route, Some(token))
            .map_err(errors::Reconnect::consumed)?;
        routes::Table::install(open, this.handler, conn, tls, peer.into(), None)
            .map_err(errors::Reconnect::consumed)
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
                    H::observer(turn.handler.as_mut(), handler::Interest::Transmit)
                {
                    observer.observe(SocketEvent::Transmit(error));
                }
                if let Some((index, _)) = turn.state.lookup(handle) {
                    region::Seed::scope(&mut turn.state.table, |seed, table| {
                        table.retire(index, handle, turn.handler.as_mut(), now.into_raw(), seed);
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
    pub(in crate::runtime) fn shutdown(self: pin::Pin<&mut Self>) {
        self.project().state.lifecycle.shutting_down = true;
    }

    pub(in crate::runtime) fn retire(self: pin::Pin<&mut Self>, now: time::Instant) -> Step
    where
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let mut this = self.project();
        if let Some(row) = this.state.retiring() {
            if let Some((index, handle)) = row {
                region::Seed::scope(&mut this.state.table, |seed, table| {
                    table.retire(index, handle, this.handler.as_mut(), now, seed);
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
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        self.as_mut().shutdown();
        let now = proof.clock().now().into();
        while self.as_mut().retire(now).is_driven() {}
    }
}
