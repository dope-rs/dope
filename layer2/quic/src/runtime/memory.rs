use crate::{
    conn::{
        id,
        life::{accept, options, tls::clients},
        wire::ingress::events,
    },
    errors,
    runtime::{
        endpoint::{Endpoint, Schedule, Transport, control::Control, owner},
        mux::{self, auth, builder, handler, output, router},
        receive::Input,
        routing,
    },
    stream,
};
use dope::core::driver::{
    self,
    life::{Install, Lifecycle, finish::Finish},
    route::{self, kind},
    schedule::{self, app, clock, ready},
    settings::{self, claim, demands, errors::Claim},
    storage,
};
use dope::core::executor::{self, work::Cycle};
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use mux::app::{Driver, drive, has_work};
use o3::mem::quota;
use o3::{
    alloc,
    base::cell::region::Identity,
    buffer::{resident, storage::provided},
};
use output::{gate::Gate, quantum::Quantum};
use ready::task::owner::Capacity;
use route::indices::SlotIndex;
use std::{convert, net, num, ops::ControlFlow, pin};
use stream::release;
use {dope::core::dope_sys::io::reactor::event::Report, o3::base::num::Epoch};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlanError {
    Mux(builder::Error),
    LinkCapacity {
        actual: usize,
        maximum: usize,
    },
    Flight {
        actual: u32,
    },
    Retained {
        capacity: usize,
        flight: u32,
    },
    LinkRange {
        actual: num::NonZero<u32>,
        minimum: usize,
        maximum: usize,
    },
}

#[derive(Clone, Copy)]
struct Limits {
    entries: num::NonZero<u32>,
    flight: num::NonZero<u32>,
}

#[derive(Clone, Copy)]
pub struct Plan<const ID: u8> {
    mux: builder::Plan,
    link: Limits,
}

impl<const ID: u8> Plan<ID> {
    pub fn try_new(
        conns: usize,
        outgoing: usize,
        bytes: usize,
        links: usize,
        resident: u32,
    ) -> Result<Self, PlanError> {
        let mux = builder::Plan::try_new(conns, outgoing, bytes).map_err(PlanError::Mux)?;
        let entries = u32::try_from(links)
            .ok()
            .and_then(num::NonZero::new)
            .ok_or(PlanError::LinkCapacity {
                actual: links,
                maximum: u32::MAX as usize,
            })?;
        let flight = num::NonZero::new(resident).ok_or(PlanError::Flight { actual: resident })?;
        if (entries.get() as usize)
            .checked_mul(flight.get() as usize)
            .is_none()
        {
            return Err(PlanError::Retained {
                capacity: links,
                flight: flight.get(),
            });
        }
        if entries.get() < 2 || entries.get() as usize > mux.outgoing() {
            return Err(PlanError::LinkRange {
                actual: entries,
                minimum: 2,
                maximum: mux.outgoing(),
            });
        }
        Ok(Self {
            mux,
            link: Limits { entries, flight },
        })
    }

    pub fn bind_client<'d, const CLIENT: u8, H>(
        self,
        handler: H,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Endpoint<'d, CLIENT, H, stream::RecvBuffer<'d, false>, (), owner::Owned, ()>,
        builder::Failure,
    >
    where
        H: handler::Handler<'d, CLIENT, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    {
        let (state, retry) = router::State::<
            'd,
            auth::Owned<routing::Plain, id::Driver<'d>>,
            H::Connection,
            CLIENT,
            stream::RecvBuffer<'d, false>,
        >::try_new(self.mux, driver, routing::Plain, None)?;
        Ok(Endpoint {
            input: (),
            mux: router::Router {
                state,
                server: None,
                retry,
                handler,
            },
            app: (),
            transport: (),
        })
    }

    pub const fn link<const FROM: u8, const TO: u8>(
        self,
        local: net::SocketAddr,
        peer: net::SocketAddr,
    ) -> LinkPlan<FROM, TO> {
        LinkPlan {
            limits: self.link,
            local,
            peer,
        }
    }
}

#[derive(Debug)]
pub enum BindError {
    Mux(builder::Failure),
    Ready(ready::Capacity),
}

impl<const ID: u8> Plan<ID> {
    pub fn binding<'d>(&self, driver: driver::Reference<'d>) -> driver::Binding<'d> {
        driver::Binding::new(driver.timer(), self.mux.owners())
    }

    pub fn bind<'d, H, A>(
        self,
        auth: accept::Authority<ID>,
        handler: H,
        app: A,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, Run<'d, ID, A>, owner::Owned, ()>,
        BindError,
    >
    where
        H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
        A: Driver<'d, H, ID, stream::RecvBuffer<'d, false>>,
    {
        let (state, retry) = router::State::<
            'd,
            auth::Owned<routing::Plain, id::Driver<'d>>,
            H::Connection,
            ID,
            stream::RecvBuffer<'d, false>,
        >::try_new(self.mux, driver, routing::Plain, Some(&auth))
        .map_err(BindError::Mux)?;
        let mux = router::Router {
            state,
            server: Some(auth),
            retry,
            handler,
        };
        let view = driver.driver_ref();
        let target = view
            .targets::<route::KeyTag<ID>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        let ready = view
            .ready()
            .make_slot(target.dispatch())
            .map_err(BindError::Ready)?;
        Ok(Endpoint {
            input: (),
            mux,
            app: Run {
                app,
                work: Work::FIRST,
                ready,
            },
            transport: (),
        })
    }
}

impl<const ID: u8> settings::Resource for Plan<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        let conns = self.mux.owners();
        let tasks = Capacity::new(conns.count().saturating_add(1));
        needs.include(
            claim::Claim::new(settings::Routes::singleton::<route::KeyTag<ID>>())
                .schedule(demands::Schedule::new(tasks.into(), conns.into())),
        )
    }
}

#[derive(Clone, Copy)]
pub struct LinkPlan<const FROM: u8, const TO: u8> {
    limits: Limits,
    local: net::SocketAddr,
    peer: net::SocketAddr,
}

impl<const FROM: u8, const TO: u8> LinkPlan<FROM, TO> {
    pub fn try_arena(self) -> Result<provided::raw::Arena<output::Flight, Self>, alloc::Error> {
        Ok(provided::raw::Arena::try_allocate(self.limits.entries)?.initialize(self))
    }
}

impl<const FROM: u8, const TO: u8> settings::Resource for LinkPlan<FROM, TO> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        needs.include(claim::Claim::new(settings::Routes::EMPTY).domains(settings::Domain::ONE))
    }
}

pub struct Provided<'d, const FROM: u8, const TO: u8> {
    arena: provided::raw::Root<'d, output::Flight, LinkPlan<FROM, TO>>,
    receive: resident::Budget<'d>,
    flush: Gate,
}

impl<'d, const FROM: u8, const TO: u8> Provided<'d, FROM, TO> {
    pub fn try_new(
        arena: provided::raw::Root<'d, output::Flight, LinkPlan<FROM, TO>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, storage::Exhausted> {
        let limits = arena.context().limits;
        let retained = limits.entries.get() as usize * limits.flight.get() as usize;
        let receive = driver.storage().allocator().try_budget(retained)?;
        Ok(Self {
            arena,
            receive,
            flush: Gate::new(),
        })
    }

    pub fn attach<H, A>(
        self,
        endpoint: Endpoint<'d, FROM, H, stream::RecvBuffer<'d, false>, A, owner::Owned, ()>,
    ) -> Endpoint<'d, FROM, H, stream::RecvBuffer<'d, false>, A, owner::Owned, Self>
    where
        H: handler::Handler<'d, FROM, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    {
        Endpoint {
            input: (),
            mux: endpoint.mux,
            app: endpoint.app,
            transport: self,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime) enum Work {
    Application,
    Transport,
}

pub struct Run<'d, const ID: u8, A> {
    app: A,
    work: Work,
    ready: ready::Slot<'d, route::KeyTag<ID>>,
}

#[derive(Debug)]
pub enum Error<'d, const FROM: u8, const TO: u8> {
    Source(errors::Transmit<id::Driver<'d>, FROM>),
    Destination(errors::Transmit<id::Driver<'d>, TO>),
    WrongPeer {
        actual: net::SocketAddr,
        expected: net::SocketAddr,
    },
    FlightTooLarge {
        resident_bytes: usize,
        limit: usize,
    },
    Projection {
        projected: usize,
        resident: u32,
    },
    Receive(errors::Receive),
}

impl<'d, const ID: u8, const TO: u8, H, A>
    Control<'_, 'd, ID, H, stream::RecvBuffer<'d, false>, A, owner::Owned, Provided<'d, ID, TO>>
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
{
    pub fn connect(
        &mut self,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        options: options::Options,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        let mux = self.endpoint.as_mut().project().mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        Identity::scope(|brand| {
            mux.state.route_in(
                mux.handler,
                brand,
                ceiling,
                peer,
                auth,
                options,
                routing::Plain,
                now.into_raw(),
            )
        })
    }
}

impl<'d, const ID: u8, const TO: u8, H, A>
    Control<'_, 'd, ID, H, stream::RecvBuffer<'d, false>, A, owner::Owned, Provided<'d, ID, TO>>
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    pub fn relay<DH, DA>(
        &mut self,
        dst: &mut Control<
            '_,
            'd,
            TO,
            DH,
            stream::RecvBuffer<'d, false>,
            DA,
            owner::Owned,
            Provided<'d, TO, ID>,
        >,
        now: clock::Moment<'d>,
    ) -> Result<usize, Error<'d, ID, TO>>
    where
        DH: handler::Handler<'d, TO, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut DH>: release::Sink<id::Handle<id::Driver<'d>, TO>>,
        for<'h, 'peer> pin::Pin<&'h mut DH>:
            events::Sink<id::Handle<id::Driver<'d>, TO>, &'peer net::SocketAddr>,
    {
        let mut source = self.endpoint.as_mut().project();
        source.transport.flush.open();
        if let Some(flight) = source.transport.arena.pop_returned() {
            source
                .mux
                .as_mut()
                .project()
                .state
                .outgoing
                .cache
                .recycle(flight.into_storage());
        }
        source
            .mux
            .as_mut()
            .drive_output(now)
            .map_err(Error::Source)?;
        let mut quantum = Quantum::new();
        loop {
            if source.mux.state.outgoing.pending.is_empty() {
                break;
            }
            let Some(vacant) = source.transport.arena.vacant() else {
                source.transport.flush.block();
                break;
            };
            let Some(credit) = quantum.credit() else {
                break;
            };
            let project = source.mux.as_mut().project();
            let pending = &mut project.state.outgoing.pending;
            let Some(front) = pending.flights.front_entry() else {
                break;
            };
            let count = front.get().packet_count();
            let Some(grant) = credit.try_reserve(count) else {
                break;
            };
            let (flight, restore) = front.take();
            let packets = &mut pending.packets;
            let bytes = &mut pending.bytes;
            let queued = *packets - count.get();
            let left = *bytes - flight.byte_len();
            let plan = source.transport.arena.context();
            let actual = flight.addr();
            if actual != plan.peer {
                drop(vacant);
                restore.push_front(flight);
                return Err(Error::WrongPeer {
                    actual,
                    expected: plan.peer,
                });
            }
            let resident = flight.resident();
            let limit = plan.limits.flight.get() as usize;
            if resident > limit {
                drop(vacant);
                restore.push_front(flight);
                return Err(Error::FlightTooLarge {
                    resident_bytes: resident,
                    limit,
                });
            }
            let segment = flight
                .segment_size()
                .map_or(num::NonZero::<usize>::MAX, num::NonZero::<usize>::from);
            let mut transfer = match vacant.try_insert(flight, resident as u32) {
                Ok(transfer) => transfer,
                Err(rejected) => {
                    let (flight, error) = rejected.into_parts();
                    restore.push_front(flight);
                    return Err(Error::Projection {
                        projected: error.projected(),
                        resident: error.resident(),
                    });
                }
            };
            let retainer = Retainer::from_budget(source.transport.receive);
            let received = 'receive: {
                let mut target = dst.endpoint.as_mut().project();
                for prefix in transfer.chunks_mut(segment) {
                    if let Err(error) = <stream::RecvBuffer<'d, false> as Input<'d>>::recv(
                        target.mux.as_mut(),
                        plan.local,
                        Packet::from_prefix(prefix),
                        retainer,
                        now.into_raw(),
                    ) {
                        break 'receive Err(error);
                    }
                }
                Ok(())
            };
            drop(transfer);
            *packets = queued;
            *bytes = left;
            drop(restore);
            if let Some(flight) = source.transport.arena.pop_returned() {
                source
                    .mux
                    .as_mut()
                    .project()
                    .state
                    .outgoing
                    .cache
                    .recycle(flight.into_storage());
            }
            received.map_err(Error::Receive)?;
            if grant.commit().is_exhausted() {
                break;
            }
        }
        dst.endpoint
            .as_mut()
            .project()
            .mux
            .drive_output(now)
            .map_err(Error::Destination)?;
        Ok(quantum.packets())
    }
}

impl<'d, const ID: u8, const TO: u8> Transport<'d, ID> for Provided<'d, ID, TO> {
    type Buffer = stream::RecvBuffer<'d, false>;
    type Input = ();
    type Scope = convert::Infallible;
}

impl<'d, const ID: u8, const TO: u8, H> Schedule<'d>
    for Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, (), owner::Owned, Provided<'d, ID, TO>>
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    type Cycle = ();
    type Context = ();
    const ROUTES: settings::Routes = settings::Routes::EMPTY;

    fn cursor(self: pin::Pin<&mut Self>) -> &mut () {
        self.project().app
    }
    fn step(
        self: pin::Pin<&mut Self>,
        _: (),
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
        _: &mut (),
    ) -> quota::Admission<bool> {
        self.project().mux.transport(now, work)
    }
}

impl<'d, const ID: u8, const TO: u8, H, A> Schedule<'d>
    for Endpoint<
        'd,
        ID,
        H,
        stream::RecvBuffer<'d, false>,
        Run<'d, ID, A>,
        owner::Owned,
        Provided<'d, ID, TO>,
    >
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    A: Driver<'d, H, ID, stream::RecvBuffer<'d, false>>,
    for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    type Cycle = Work;
    type Context = ();
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&mut Self>) -> &mut Work {
        &mut self.project().app.work
    }
    fn step(
        self: pin::Pin<&mut Self>,
        source: Work,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        _: &mut (),
    ) -> quota::Admission<bool> {
        let mut this = self.project();
        match source {
            Work::Application => {
                let mux = this.mux.as_mut().project();
                if has_work(&this.app.app, mux.handler.as_ref(), mux.state) {
                    drive(
                        &mut this.app.app,
                        mux.handler,
                        mux.state,
                        this.app.ready.target(),
                        now,
                        work,
                        driver,
                    )
                } else {
                    quota::Admission::Empty
                }
            }
            Work::Transport => this.mux.transport(now, work),
        }
    }

    fn has_work(owner: pin::Pin<&Self>) -> bool {
        let this = owner.project_ref();
        has_work(
            &this.app.app,
            this.mux.project_ref().handler,
            &this.mux.state,
        )
    }
}

// SAFETY: each installed root retains the exact router, provided arena loan and
// optional ready slot until retirement. Explicit relay owns all ciphertext transfer.
unsafe impl<'d, const ID: u8, const TO: u8, H, A> executor::raw::App<'d>
    for Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, A, owner::Owned, Provided<'d, ID, TO>>
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
    Self: Schedule<'d, Context = ()>,
{
    const ROUTES: settings::Routes = <Self as Schedule<'d>>::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = <Self as Schedule<'d>>::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let now = driver.driver_ref().clock().now();
        if owner.as_ref().get_ref().mux.state.lifecycle.shutting_down {
            owner.drain(now, turn.app());
        } else {
            owner.drive_work(now, turn.app(), driver.context(), &mut ());
        }
    }

    fn install(owner: pin::Pin<&mut Self>, _: Install<'_, 'd>) {
        owner.project().mux.opened();
    }

    unsafe fn activate<'a, 'driver, 'turn>(
        _: pin::Pin<&'a mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if <Self as Schedule<'d>>::ROUTES.has_route(target.route()) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn shutdown(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        owner.as_mut().project().mux.shutdown();
        owner.drain(driver.driver_ref().clock().now(), turn.app());
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = owner.project_ref();
        if this.mux.state.lifecycle.shutting_down {
            return if this.mux.is_done() {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            };
        }
        if <Self as Schedule<'d>>::has_work(owner) {
            return ControlFlow::Break(());
        }
        let output = !this.mux.state.outgoing.pending.is_empty()
            && (this.transport.flush.is_open() || this.transport.arena.has_returned());
        let now = view.clock().now();
        let native = this.mux.schedule(now.into_raw());
        if output || native.is_break() {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && let ControlFlow::Continue(Some(at)) = native
        {
            waits.until(now.deadline_at(at));
        }
        ControlFlow::Continue(())
    }

    fn finish(
        mut owner: pin::Pin<&mut Self>,
        _: Install<'_, 'd>,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        owner.as_mut().project().mux.finish(proof);
        owner.project().mux.finalized(None);
    }
}
