use crate::{
    conn::{
        self, id,
        life::{options::Options, status},
        wire::path::local::{self, routes},
    },
    errors,
    proto::cid::Schedule,
    runtime::{
        endpoint::sealed::Storage,
        mux::{
            self, auth, builder,
            builder::Failure,
            manage,
            router::{Binding, Server, routing::issuer, sealed::phase::PhaseGraph},
        },
        routing::{Direct, Dispatch, LocalRoute as _, Sealed, Shard, Spread},
    },
    stream,
    wire::packet::long::retry,
};
use dope::core::driver::{self, schedule::clock};
use o3::depot::{capacity, queue::links};
use std::{ops::ControlFlow, time};

pub struct Challenge {
    pub(in crate::runtime::mux::router) key: retry::Key,
    pub(in crate::runtime::mux::router) dispatch: Dispatch,
}

pub enum Gate<'a> {
    Direct(Option<&'a retry::Key>),
    Spread(&'a mut Challenge),
}

pub trait Install<F>: Sealed {
    type State;

    fn install(self, home: F, cfg: &Options) -> Result<Self::State, builder::Failure>;
    fn gate(state: &mut Self::State, vacant: bool) -> Option<Gate<'_>>;
}

impl<F> Install<F> for Direct {
    type State = Option<retry::Key>;

    fn install(self, _: F, cfg: &Options) -> Result<Self::State, builder::Failure> {
        cfg.security
            .require_address_validation
            .then(retry::Key::try_new)
            .transpose()
            .map_err(Failure::Retry)
    }

    fn gate(state: &mut Self::State, vacant: bool) -> Option<Gate<'_>> {
        match state.as_ref() {
            None if !vacant => None,
            key => Some(Gate::Direct(key)),
        }
    }
}

impl Install<Shard> for Spread {
    type State = Challenge;

    fn install(self, home: Shard, _: &Options) -> Result<Self::State, builder::Failure> {
        use crate::runtime::mux::router::Error;
        let key = retry::Key::try_new().map_err(Failure::Retry)?;
        let dispatch = Dispatch::try_new(self, home)
            .map_err(Error::Dispatch)
            .map_err(Failure::Storage)?;
        Ok(Challenge { key, dispatch })
    }

    fn gate(state: &mut Self::State, _: bool) -> Option<Gate<'_>> {
        Some(Gate::Spread(state))
    }
}

pub struct State<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) binding: Binding<'d, A, DOMAIN>,
    pub(crate) table: routes::Table<'d, A, C, DOMAIN, B>,
    pub(crate) outgoing: Storage,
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
        let (index, epoch, local) = self.table.registry.find_cid(bytes, hash)?;
        Some((self.binding.domain.handle(index.position(), epoch), local))
    }

    pub(in crate::runtime::mux::router) fn retiring(
        &mut self,
    ) -> Option<Option<(links::Index, id::Handle<A::Identity, DOMAIN>)>> {
        let row = self
            .table
            .registry
            .entries
            .scan(self.lifecycle.cursor as u32, u32::MAX)
            .next()?;
        self.lifecycle.cursor += 1;
        Some(row.map(|(index, epoch, _slot)| {
            (index, self.binding.domain.handle(index.position(), epoch))
        }))
    }

    pub fn sole(&self) -> Option<id::Handle<A::Identity, DOMAIN>> {
        if self.table.registry.active != 1 {
            return None;
        }
        let (index, epoch, _) = self
            .table
            .registry
            .entries
            .scan(0, u32::MAX)
            .flatten()
            .next()?;
        Some(self.binding.domain.handle(index.position(), epoch))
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

    fn index(&self, handle: id::Handle<A::Identity, DOMAIN>) -> Option<links::Index> {
        if !handle.belongs_to(self.binding.domain) {
            return None;
        }
        Some(links::Index::from(handle.position()))
    }

    pub(in crate::runtime::mux::router) fn lookup(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Option<Found<'_, routes::Slot<'d, C, DOMAIN, B, A::Session>>> {
        let index = self.index(handle)?;
        let (epoch, slot) = self.table.registry.entries.get(index)?;
        (epoch == handle.generation()).then_some((index, slot))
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
        let invalid = errors::Access::InvalidHandle;
        let index = self.index(handle).ok_or(invalid)?;
        let (epoch, slot) = self.table.registry.entries.get_mut(index).ok_or(invalid)?;
        if epoch != handle.generation() {
            return Err(invalid);
        }
        if slot.conn.view().output().lifecycle.state.is_closing() {
            return Err(errors::Access::Closed);
        }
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
        let mut started = 0;
        if self.table.registry.active != 0 {
            let start = u32::from(schedule.cursor);
            let issued = self.table.registry.entries.len() as u32;
            let end = (start + u32::from(schedule.scan_budget.get())).min(issued);
            for index in links::Index::positions(start..end) {
                let Some((_, slot)) = self.table.registry.entries.get_mut(index) else {
                    continue;
                };
                let queued = slot.rotate();
                self.table.settle(&mut self.binding, index, now, None);
                started += usize::from(matches!(queued, local::Rotation::Queued));
            }
            if end < issued {
                schedule.cursor = end as u16;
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
        server: Option<A::Server>,
    ) -> Result<(Self, Option<Server<'d, A, DOMAIN>>), builder::Failure>
    where
        A: auth::Mode<
                'd,
                DOMAIN,
                Identity = id::Driver<'d>,
                Random = <id::Driver<'d> as issuer::Binding>::Authority,
            >,
    {
        let slots = limits.conns();
        let packets = capacity::Count::new(limits.queue.count().get());
        let bytes = limits.bytes();
        let domain = id::Domain::for_driver(driver).ok_or(Failure::Connection(
            errors::Connect::IdentifierSpaceExhausted,
        ))?;
        let issuer = issuer::Issuer::for_driver(driver)
            .map_err(errors::Connect::RandomSpaceExhausted)
            .map_err(Failure::Connection)?;
        let format = route.format();
        let (route, place) = route.into_local()?;
        let binding: Binding<'d, A, DOMAIN> = Binding {
            domain,
            route,
            issuer,
            opening_lifetime: limits.opening_lifetime,
        };
        let table = routes::Table::try_new(slots, &binding).map_err(Failure::Storage)?;
        let server = match server {
            Some(auth) => Some(Server {
                gate: place.install(format, A::config(&auth).0)?,
                authority: auth,
            }),
            None => None,
        };
        let mut state = Self {
            binding,
            table,
            outgoing: Storage::try_new(packets, bytes).map_err(|error| Failure::Output {
                packets,
                bytes,
                error,
            })?,
            backlog: 0,
            phase: PhaseGraph::default(),
            receive_workspace: conn::Workspace::try_new().map_err(Failure::Workspace)?,
            lifecycle: manage::State::default(),
        };
        state.outgoing.cache.gso = limits.gso;
        Ok((state, server))
    }
}
