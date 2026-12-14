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
        routing::{Direct, Dispatch, LocalRoute as _, Sealed, Spread},
    },
    stream,
    wire::packet::long::retry,
};
use dope::core::driver::{self, schedule::clock};
use o3::depot::{capacity, queue::links};
use std::{ops::ControlFlow, time};

pub enum Gate<'a> {
    Direct(Option<&'a retry::Key>),
    Spread(&'a mut Dispatch),
}

pub trait Install: Sealed {
    type State;

    fn install(self, cfg: &Options) -> Result<Self::State, builder::Failure>;
    fn gate(state: &mut Self::State, vacant: bool) -> Option<Gate<'_>>;
}

impl Install for Direct {
    type State = Option<retry::Key>;

    fn install(self, cfg: &Options) -> Result<Self::State, builder::Failure> {
        cfg.security
            .validation
            .as_ref()
            .is_some_and(|policy| policy.required)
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

impl Install for Spread {
    type State = Dispatch;

    fn install(self, _: &Options) -> Result<Self::State, builder::Failure> {
        use crate::runtime::mux::router::Error;
        let key = retry::Key::try_new().map_err(Failure::Retry)?;
        Dispatch::try_new(self, key)
            .map_err(Error::Dispatch)
            .map_err(Failure::Storage)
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
        let (index, epoch, local) = routes::Registry::lookup(&self.table.entries, bytes, hash)?;
        Some((self.binding.domain.handle(index.position(), epoch), local))
    }

    pub fn sole(&self) -> Option<id::Handle<A::Identity, DOMAIN>> {
        if self.table.registry.active != 1 {
            return None;
        }
        let (index, epoch, _) = self.table.entries.scan(0, u32::MAX).flatten().next()?;
        Some(self.binding.domain.handle(index.position(), epoch))
    }

    /// Stops at runnable work, retaining its exact deadline for observations.
    pub fn schedule(
        &self,
        now: clock::Moment<'d>,
    ) -> ControlFlow<time::Instant, Option<time::Instant>> {
        let now = now.into_raw();
        let table = &self.table;
        if !table.entries.state()[mux::NOTIFY_QUEUE].is_empty()
            || !table.entries.state()[mux::REAP_QUEUE].is_empty()
            || self.outgoing.flushable(table, self.backlog).is_some()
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

    pub(in crate::runtime::mux::router) fn index(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Option<links::Index> {
        if !handle.belongs_to(self.binding.domain) {
            return None;
        }
        Some(links::Index::from(handle.position()))
    }

    pub fn inspect(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Option<(&C, status::View<'_, 'd, DOMAIN, B>)> {
        let index = self.index(handle)?;
        let (epoch, slot) = self.table.entries.get(index)?;
        if epoch != handle.generation() {
            return None;
        }
        Some((slot.connection.as_ref()?, slot.conn.view()))
    }

    pub(crate) fn try_index(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<links::Index, errors::Access> {
        if self.lifecycle.shutting_down {
            return Err(errors::Access::Closed);
        }
        self.index(handle).ok_or(errors::Access::InvalidHandle)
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
            let issued = self.table.entries.len() as u32;
            let end = (start + u32::from(schedule.scan_budget.get())).min(issued);
            for index in links::Index::positions(start..end) {
                let Some(mut row) = self.table.entries.resident(index) else {
                    continue;
                };
                let queued = row.get_mut().rotate();
                self.table
                    .registry
                    .settle(&mut self.binding, &mut row, now, None);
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
        let (route, place) = route.into_local()?;
        let binding: Binding<'d, A, DOMAIN> = Binding {
            domain,
            route,
            issuer,
            keys: Default::default(),
            opening_lifetime: limits.opening_lifetime,
        };
        let table = routes::Table::try_new(slots, &binding).map_err(Failure::Storage)?;
        let server = match server {
            Some(auth) => Some(Server {
                gate: place.install(A::config(&auth).0)?,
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
