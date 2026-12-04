use crate::{
    conn::{
        id,
        life::{options, tls::clients},
        wire::ingress::events,
    },
    errors,
    runtime::{
        endpoint::{self, Control, Endpoint, Schedule, Transport, owner},
        mux::{self, builder, handler, output},
        receive::Input,
        routing,
    },
    stream,
};
use dope::core::dope_sys::io::reactor::event::Report;
use dope::core::driver::{
    self,
    life::{Install, Lifecycle, finish::Finish},
    route::{self, kind},
    schedule::{self, app, clock, ready},
    settings, storage,
};
use dope::core::executor;
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use mux::app::{Driver, drive, has_work};
use o3::mem::quota;
use o3::{
    base::cell::region::Identity,
    buffer::{resident, storage::provided},
};
use output::{gate::Gate, quantum::Quantum};
use std::{convert, net, num, ops::ControlFlow, pin};
use stream::release;

mod linkplan;
mod plan;
pub use linkplan::LinkPlan;
pub use plan::Plan;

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

#[derive(Debug)]
pub enum BindError {
    Mux(builder::Failure),
    Ready(ready::Capacity),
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

    fn recycle(&self, cache: &mut endpoint::raw::Cache) {
        if let Some(flight) = self.arena.pop_returned() {
            cache.recycle(flight.into_storage());
        }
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
        mut options: options::Options,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        let mux = self.endpoint.as_mut().project().mux.project();
        Identity::scope(|brand| {
            mux.state.route_in(
                mux.handler,
                brand,
                peer,
                auth,
                &mut options,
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
        source
            .transport
            .recycle(&mut source.mux.as_mut().project().state.outgoing.cache);
        source
            .mux
            .as_mut()
            .try_output(now)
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
            let flight = front.get();
            let plan = source.transport.arena.context();
            let actual = flight.addr();
            if actual != plan.peer {
                return Err(Error::WrongPeer {
                    actual,
                    expected: plan.peer,
                });
            }
            let resident = flight.resident();
            let limit = plan.limits.flight.get() as usize;
            if resident > limit {
                return Err(Error::FlightTooLarge {
                    resident_bytes: resident,
                    limit,
                });
            }
            let segment = flight.segment_len();
            let bytes = flight.byte_len();
            let (flight, restore) = front.take();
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
                        now,
                    ) {
                        break 'receive Err(error);
                    }
                }
                Ok(())
            };
            drop(transfer);
            pending.consume(count, bytes);
            source.transport.recycle(&mut project.state.outgoing.cache);
            received.map_err(Error::Receive)?;
            if grant.commit().is_exhausted() {
                break;
            }
        }
        dst.endpoint
            .as_mut()
            .project()
            .mux
            .try_output(now)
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
        let native = this.mux.state.schedule(now.into_raw());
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
