use crate::{
    conn::{
        self, id,
        life::status,
        wire::path::local::{self, routes},
    },
    errors,
    proto::cid::Schedule,
    runtime::{
        endpoint,
        mux::{
            self, auth, builder, manage,
            router::{Binding, routing::issuer, sealed::phase::PhaseGraph},
        },
    },
    stream,
    wire::packet::long::retry,
};
use dope::core::driver::{self, schedule::clock};
use o3::depot::{self, capacity, queue::links};
use std::{ops::ControlFlow, time};

pub struct State<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) binding: Binding<'d, A, DOMAIN>,
    pub(crate) table: routes::Table<'d, A, C, DOMAIN, B>,
    pub(crate) outgoing: endpoint::raw::Storage,
    pub(in crate::runtime::mux::router) backlog: usize,
    pub(in crate::runtime::mux::router) phase: PhaseGraph,
    pub(crate) receive_workspace: conn::Workspace,
    pub(in crate::runtime) lifecycle: manage::State,
}

type Found<'a, S> = (links::Index, &'a S);
type Selected<'a, S> = Result<(links::Index, &'a mut S), errors::Access>;

impl<'d, A, C, const DOMAIN: u8, B> State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub const fn domain(&self) -> id::Domain<A::Identity, DOMAIN> {
        self.binding.domain
    }

    pub(in crate::runtime::mux::router) fn resolve(
        &self,
        bytes: &[u8],
        hash: u64,
    ) -> Option<(id::Handle<A::Identity, DOMAIN>, Option<local::Key>)> {
        let (index, local) = self.table.registry.find_cid(bytes, hash)?;
        // SAFETY: the CID chain retains this initialized row and generation.
        let storage = &unsafe { self.table.registry.entries.get_unchecked(index.get()) }.value;
        Some((
            self.binding
                .domain
                .handle(index.position(), storage.metadata().get()),
            local,
        ))
    }

    pub(in crate::runtime::mux::router) fn retiring(
        &mut self,
    ) -> Option<Option<(links::Index, id::Handle<A::Identity, DOMAIN>)>> {
        let raw = self.lifecycle.cursor;
        let row = &self.table.registry.entries.get(raw)?.value;
        self.lifecycle.cursor += 1;
        Some(row.get().map(|_slot| {
            // SAFETY: the admitted row count excludes the reserved sentinel.
            let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
            (
                index,
                self.binding
                    .domain
                    .handle(index.position(), row.metadata().get()),
            )
        }))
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

    pub(in crate::runtime::mux::router) fn lookup(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Option<Found<'_, routes::Slot<'d, C, DOMAIN, B, A::Session>>> {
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
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Selected<'_, routes::Slot<'d, C, DOMAIN, B, A::Session>> {
        if self.lifecycle.shutting_down {
            return Err(errors::Access::Closed);
        }
        let (index, slot) = self.lookup(handle).ok_or(errors::Access::InvalidHandle)?;
        if slot.conn.view().output().lifecycle.state.is_closing() {
            return Err(errors::Access::Closed);
        }
        // SAFETY: lookup admitted this occupied generation and this borrow excludes mutation.
        let slot = unsafe {
            self.table
                .registry
                .entries
                .get_unchecked_mut(index.get())
                .value
                .project_mut()
        };
        Ok((index, slot))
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
    pub(in crate::runtime) fn try_new(
        limits: builder::Plan,
        driver: &mut driver::Local<'d>,
        route: A::LocalRoute,
        server: Option<&A::Server>,
    ) -> Result<(Self, Option<retry::Key>), builder::Failure>
    where
        A: auth::Mode<
                'd,
                DOMAIN,
                Identity = id::Driver<'d>,
                Random = <id::Driver<'d> as issuer::Binding>::Authority,
            >,
    {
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
