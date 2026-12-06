use crate::{
    conn::{
        self, id,
        life::{Reconnect, options, status, tls::clients},
        wire::{
            ingress::{self, events},
            path::local::{self, routes},
        },
    },
    errors,
    proto::{cid::Schedule, path::Peer},
    runtime::{
        endpoint,
        mux::{
            self, auth, builder, handler, manage,
            router::{
                Binding,
                opening::Opening,
                phase::PhaseGraph,
                reply::Reply,
                routing::{issuer, packets},
            },
        },
        routing::{LocalRoute as _, PeerRoute},
    },
    security::relay::Ticket,
    stream,
    wire::packet::{
        cid,
        long::{self, retry},
        version,
    },
};
use dope::core::driver::{self, schedule::clock};
use dope_sys::io::socket::route::selector;
use o3::{
    base::cell::region::Identity,
    buffer::{self, bytes::scope::Owner},
    depot::{self, capacity, queue::links},
};
use std::{
    net,
    ops::{ControlFlow, Deref},
    pin, time,
};

pub struct State<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) binding: Binding<'d, A, DOMAIN>,
    pub(crate) table: routes::Table<'d, A, C, DOMAIN, B>,
    pub(crate) outgoing: endpoint::raw::Storage,
    pub(super) backlog: usize,
    pub(super) phase: PhaseGraph,
    pub(crate) receive_workspace: conn::Workspace,
    pub(in crate::runtime) lifecycle: manage::State,
}

impl<'d, A, H, const DOMAIN: u8, B> super::Router<'d, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
{
    pub(in crate::runtime) fn recv_input<I, P>(
        mut self: pin::Pin<&mut Self>,
        from: net::SocketAddr,
        input: I,
        keep: P,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + buffer::raw::Store,
        for<'p> &'p mut I: long::raw::Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as long::raw::Sequence>::First, B>,
    {
        let this = self.as_mut().project();
        let root = this.state;
        let mut handler = this.handler;
        let server = this.server.as_ref();
        if root.lifecycle.shutting_down {
            return Ok(());
        }
        let outer = input.as_ref().len();
        let (from, input) = match root.binding.route.prefix() {
            None => (Peer::from(from), input),
            Some(plan) => Owner::with(input, |owner| {
                match plan
                    .try_parse(owner.view())
                    .map_err(errors::Receive::Framing)?
                {
                    selector::Frame::Direct => Ok((Peer::from(from), owner.into_inner())),
                    selector::Frame::Prefixed {
                        prefix,
                        remaining: rest,
                    } => {
                        let ticket = Ticket::try_from(prefix).map_err(errors::Receive::Relay)?;
                        Ok((Peer::relayed(from, ticket), owner.project(rest)))
                    }
                }
            })?,
        };
        if server.is_some()
            && let Some(request) = version::Unsupported::decode(input.as_ref())
        {
            if Reply::reset(root, server, from, input.as_ref(), now)? {
                return Ok(());
            }
            if long::is_initial_size(input.as_ref().len()) {
                Reply::version(&mut root.outgoing, from, request)?;
            }
            return Ok(());
        }
        let header = packets::Header::new(input.as_ref());
        let Some(bytes) = header.dcid::<A::LocalRoute>() else {
            Reply::reset(root, server, from, input.as_ref(), now)?;
            return Ok(());
        };
        let hash = root.table.registry.cids.state().hash(bytes);
        if let Some((index, local)) = root.table.registry.find_cid(bytes, hash) {
            let storage = &unsafe { root.table.registry.entries.get_unchecked(index.get()) }.value;
            let handle = root
                .binding
                .domain
                .handle(index.position(), storage.metadata().get());
            let observer = events::Datagram::new(
                &mut handler,
                handle,
                from.socket_addr(),
                input.as_ref().len(),
            );
            return super::Set::new(root, now).receive_routed(
                observer,
                local,
                from,
                outer,
                long::Datagram::protected(input),
                keep,
            );
        }
        if Reply::reset(root, server, from, input.as_ref(), now)? || !header.is_initial() {
            return Ok(());
        }
        self.accept_initial(from, outer, input, hash, keep, now)
    }

    pub(crate) fn route_in<R, Q>(
        self: pin::Pin<&mut Self>,
        scope: Identity<'_>,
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
        open.install(this.handler, scope, conn, tls, peer.into(), None)
    }

    pub(crate) fn reconnect_in<R, Q>(
        self: pin::Pin<&mut Self>,
        scope: Identity<'_>,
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
        open.install(this.handler, scope, conn, tls, peer.into(), None)
            .map_err(errors::Reconnect::consumed)
    }
}

impl<'d, A, C, const DOMAIN: u8, B> State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub const fn domain(&self) -> id::Domain<A::Identity, DOMAIN> {
        self.binding.domain
    }

    pub fn sole(&self) -> Option<id::Handle<A::Identity, DOMAIN>> {
        if self.table.registry.active != 1 {
            return None;
        }
        for (raw, node) in self.table.registry.entries.iter().enumerate() {
            if node.value.get().is_some() {
                let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
                return Some(
                    self.binding
                        .domain
                        .handle(index.position(), node.value.metadata().get()),
                );
            }
        }
        None
    }

    pub fn deadline(&self, now: clock::Moment<'d>) -> Option<time::Instant> {
        match self.schedule(now.into_raw()) {
            ControlFlow::Break(at) => Some(at),
            ControlFlow::Continue(at) => at,
        }
    }

    /// Stops at runnable work, retaining its exact deadline for observations.
    pub(crate) fn schedule(
        &self,
        now: time::Instant,
    ) -> ControlFlow<time::Instant, Option<time::Instant>> {
        let table = &self.table;
        if !table.registry.entries.state()[mux::NOTIFY_QUEUE].is_empty()
            || !table.registry.entries.state()[mux::REAP_QUEUE].is_empty()
            || self.outgoing.can_flush(table, self.backlog)
        {
            return ControlFlow::Break(now);
        }
        let Some(at) = table.registry.deadline() else {
            return ControlFlow::Continue(None);
        };
        if at <= now {
            ControlFlow::Break(at)
        } else {
            ControlFlow::Continue(Some(at))
        }
    }

    pub(super) fn activate(
        &mut self,
        index: links::Index,
        local: (cid::Id, u64),
        alias: Option<(cid::Id, u64)>,
        now: time::Instant,
    ) {
        self.table.publish_cids(index, local, alias);
        self.table.settle(&mut self.binding, index, now, None);
    }

    pub(super) fn lookup(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Option<(links::Index, &routes::Resident<'d, A, C, DOMAIN, B>)> {
        if !handle.belongs_to(self.binding.domain) {
            return None;
        }
        let index = links::Index::from(handle.position());
        let storage = &self.table.registry.entries.get(index.get())?.value;
        if !storage.metadata().matches(handle.generation()) {
            return None;
        }
        Some((index, storage.get()?))
    }

    pub fn inspect(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Option<(&C, status::View<'_, 'd, DOMAIN, B>)> {
        let (_, slot) = self.lookup(handle)?;
        Some((slot.connection.as_ref()?, slot.conn.view()))
    }

    pub(crate) fn select(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<links::Index, errors::Access> {
        if self.lifecycle.shutting_down {
            return Err(errors::Access::Closed);
        }
        let (index, slot) = self.lookup(handle).ok_or(errors::Access::InvalidHandle)?;
        if slot.conn.view().output().lifecycle.state.is_closing() {
            return Err(errors::Access::Closed);
        }
        Ok(index)
    }

    pub(crate) fn admission(&self) -> routes::Admission {
        if self.lifecycle.shutting_down {
            routes::Admission::Full
        } else {
            routes::Admission::from(&self.table)
        }
    }

    pub(crate) fn rotate(&mut self, schedule: &mut Schedule, now: time::Instant) -> usize {
        let Some(deadline) = schedule.deadline else {
            return 0;
        };
        if now < deadline {
            return 0;
        }
        let capacity = self.table.registry.entries.len();
        let start = usize::from(schedule.cursor);
        let mut started = 0;
        if self.table.registry.active != 0 && start < capacity {
            let end = start
                .saturating_add(usize::from(schedule.scan_budget.get()))
                .min(capacity);
            for raw in start..end {
                let queued = {
                    let storage =
                        &mut unsafe { self.table.registry.entries.get_unchecked_mut(raw) }.value;
                    let Some(slot) = storage.get_mut() else {
                        continue;
                    };
                    slot.rotate()
                };
                let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
                self.table.settle(&mut self.binding, index, now, None);
                started += usize::from(matches!(queued, local::Rotation::Queued));
            }
            if end < capacity {
                schedule.cursor = schedule.cursor.wrapping_add(schedule.scan_budget.get());
                schedule.deadline = Some(now);
                return started;
            }
        }
        schedule.cursor = 0;
        schedule.deadline = now.checked_add(time::Duration::from_nanos(schedule.interval_ns.get()));
        started
    }
}
impl<'d, A, C, const DOMAIN: u8, B> State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<
            'd,
            DOMAIN,
            Identity = id::Driver<'d>,
            Random = <id::Driver<'d> as issuer::Binding>::Authority,
        >,
    B: stream::Recv,
{
    pub(in crate::runtime) fn try_new(
        limits: builder::Plan,
        driver: &mut driver::Local<'d>,
        route: A::LocalRoute,
        server: Option<&A::Server>,
    ) -> Result<(Self, Option<retry::Key>), builder::Failure> {
        use builder::Failure;
        let slots = limits.conns();
        let packets = capacity::Count::new(limits.queue.count().get());
        let bytes = limits.bytes();
        let domain = id::Domain::for_driver(driver).ok_or(Failure::Connection(
            errors::Connect::IdentifierSpaceExhausted,
        ))?;
        let issuer = issuer::Issuer::for_driver(driver)
            .map_err(errors::Connect::RandomSpaceExhausted)
            .map_err(Failure::Connection)?;
        let binding: Binding<'d, A, DOMAIN> = Binding {
            domain,
            route,
            issuer,
            opening_lifetime: limits.opening_lifetime,
        };
        let table = routes::Table::try_new(slots, &binding).map_err(Failure::Storage)?;
        let retry = match server.map(A::config) {
            Some(config)
                if config.0.security.require_address_validation
                    && config.0.security.retry_token_secret.is_some() =>
            {
                Some(retry::Key::try_new().map_err(Failure::Retry)?)
            }
            _ => None,
        };
        let mut state = Self {
            binding,
            table,
            outgoing: endpoint::raw::Storage::try_new(packets, bytes).map_err(|error| {
                Failure::Output {
                    packets,
                    bytes,
                    error,
                }
            })?,
            backlog: 0,
            phase: PhaseGraph::default(),
            receive_workspace: conn::Workspace::try_new().map_err(Failure::Workspace)?,
            lifecycle: manage::State::default(),
        };
        for index in 0..slots.get() {
            // SAFETY: every fresh row is vacant and the admitted Limit excludes END.
            let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(index as u32) };
            unsafe {
                <routes::raw::Registry<'d, A, C, DOMAIN, B> as depot::raw::Hooks<
                    { mux::FREE_QUEUE },
                >>::chain_push(
                    &state.table.registry,
                    &state.table.registry.entries.state()[mux::FREE_QUEUE],
                    index,
                )
            };
        }
        state.outgoing.cache.gso = limits.gso;
        Ok((state, retry))
    }
}
