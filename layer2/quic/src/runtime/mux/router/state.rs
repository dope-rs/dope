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
    proto::{cid::Schedule, epoch, path::Peer},
    runtime::{
        endpoint,
        mux::{
            self, auth, builder, handler, manage,
            router::{
                Binding,
                initial::Initial,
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
use dope::runtime::civil;
use dope_sys::io::socket::route::selector;
use issuer::Source as _;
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

impl<'d, A, C, const DOMAIN: u8, B> State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub const fn domain(&self) -> id::Domain<A::Identity, DOMAIN> {
        self.binding.domain
    }

    pub(in crate::runtime) fn recv_input<H, I, P, S>(
        &mut self,
        handler: pin::Pin<&mut H>,
        server: Option<&A::Server>,
        retry: Option<&retry::Key>,
        from: net::SocketAddr,
        input: I,
        keep: P,
        now: time::Instant,
        epoch: epoch::Sample<S>,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + buffer::raw::Store,
        for<'p> &'p mut I: long::raw::Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as long::raw::Sequence>::First, B>,
        S: civil::Source,
    {
        if self.lifecycle.shutting_down {
            return Ok(());
        }
        let outer = input.as_ref().len();
        let (from, input) = match self.binding.route.prefix() {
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
            if Reply::reset(self, server, from, input.as_ref(), now)? {
                return Ok(());
            }
            if long::is_initial_size(input.as_ref().len()) {
                Reply::version(&mut self.outgoing, from, request)?;
            }
            return Ok(());
        }
        let header = packets::Header::new(input.as_ref());
        let Some(bytes) = header.dcid::<A::LocalRoute>() else {
            Reply::reset(self, server, from, input.as_ref(), now)?;
            return Ok(());
        };
        let hash = self.table.registry.cids.state().hash(bytes);
        if let Some((index, local)) = self.table.registry.find_cid(bytes, hash) {
            let storage = &unsafe { self.table.registry.entries.get_unchecked(index.get()) }.value;
            let handle = self
                .binding
                .domain
                .handle(index.position(), storage.metadata().get());
            return self.table.receive(
                &mut self.binding,
                &mut self.receive_workspace,
                index,
                handle,
                handler,
                local,
                from,
                outer,
                long::Datagram::protected(input),
                keep,
                now,
            );
        }
        if Reply::reset(self, server, from, input.as_ref(), now)? || !header.is_initial() {
            return Ok(());
        }
        let Some(server) = server else { return Ok(()) };
        let init = match long::Admission::try_new(input) {
            Ok(packet) => packet,
            Err(_) => return Ok(()),
        };
        if init.dcid().len() < 8 || self.lifecycle.admission_closed {
            return Ok(());
        }
        Initial { server, retry }.accept(self, handler, from, outer, init, hash, keep, now, epoch)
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
        let Some(at) = table.deadline() else {
            return ControlFlow::Continue(None);
        };
        if at <= now {
            ControlFlow::Break(at)
        } else {
            ControlFlow::Continue(Some(at))
        }
    }

    pub(crate) fn route_in<H, R, Q>(
        &mut self,
        handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        peer: net::SocketAddr,
        quota: Q,
        options: &mut options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        R: PeerRoute,
        Q: auth::Admission<A::Session, Authority: Deref<Target = clients::Authority>>,
    {
        let open = Opening::client(self, options)?;
        let dcid = open
            .root
            .binding
            .issuer
            .cid(route)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let (auth, tls) = quota.reserve()?;
        open.start(
            handler,
            scope,
            peer,
            options,
            dcid,
            route,
            auth.try_clone()?,
            None,
            tls,
            now,
        )
    }

    pub(crate) fn reconnect_in<H, R, Q>(
        &mut self,
        handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        quota: Q,
        options: &mut options::Options,
        again: Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Reconnect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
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
        let open = match Opening::client(self, options) {
            Ok(open) => open,
            Err(error) => return Err(errors::Reconnect::retained(error, again)),
        };
        let Some(dcid) = open.root.binding.issuer.cid(route) else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::IdentifierSpaceExhausted,
                again,
            ));
        };
        let peer = again.peer();
        let (token, auth) = again.into_parts();
        open.start(
            handler,
            scope,
            peer,
            options,
            dcid,
            route,
            auth,
            Some(token),
            tls,
            now,
        )
        .map_err(errors::Reconnect::consumed)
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
    ) -> Option<(links::Index, &routes::Slot<'d, C, DOMAIN, B, A::Session>)> {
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
