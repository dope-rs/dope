use crate::{
    conn::{
        id,
        life::{accept, options, tls::clients},
    },
    errors,
    runtime::{
        endpoint::{Endpoint, Transport, control::Control, owner},
        mux::{self, auth, builder, handler, output, router},
        receive::Input,
        routing,
    },
    stream,
};
use dope::core::driver::{
    self, route,
    schedule::{clock, ready},
    settings::{self, claim, demands},
};
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use o3::{
    alloc,
    base::cell::region::Identity,
    buffer::{resident, storage::provided},
};
use output::{gate::Gate, quantum::Quantum};
use std::{net, num, pin};

mod raw;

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
        max_connections: usize,
        outgoing_capacity: usize,
        outgoing_bytes_capacity: usize,
        link_capacity: usize,
        max_flight_resident_bytes: u32,
    ) -> Result<Self, PlanError> {
        let mux =
            builder::Plan::try_new(max_connections, outgoing_capacity, outgoing_bytes_capacity)
                .map_err(PlanError::Mux)?;
        let entries = u32::try_from(link_capacity)
            .ok()
            .and_then(num::NonZero::new)
            .ok_or(PlanError::LinkCapacity {
                actual: link_capacity,
                maximum: u32::MAX as usize,
            })?;
        let flight = num::NonZero::new(max_flight_resident_bytes).ok_or(PlanError::Flight {
            actual: max_flight_resident_bytes,
        })?;
        if (entries.get() as usize)
            .checked_mul(flight.get() as usize)
            .is_none()
        {
            return Err(PlanError::Retained {
                capacity: link_capacity,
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
        authority: accept::Authority<ID>,
        handler: H,
        app: A,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, Run<'d, ID, A>, owner::Owned, ()>,
        BindError,
    >
    where
        H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
        A: mux::app::Driver<'d, H, ID, stream::RecvBuffer<'d, false>>,
    {
        let (state, retry) = router::State::<
            'd,
            auth::Owned<routing::Plain, id::Driver<'d>>,
            H::Connection,
            ID,
            stream::RecvBuffer<'d, false>,
        >::try_new(self.mux, driver, routing::Plain, Some(&authority))
        .map_err(BindError::Mux)?;
        let mux = router::Router {
            state,
            server: Some(authority),
            retry,
            handler,
        };
        let reference = driver.driver_ref();
        let target = reference
            .targets::<route::KeyTag<ID>>()
            .bind(route::indices::SlotIndex::ZERO, route::Epoch::INITIAL);
        let ready = reference
            .ready()
            .make_slot(target.dispatch())
            .map_err(BindError::Ready)?;
        Ok(Endpoint {
            input: (),
            mux,
            app: Run {
                app,
                work: WorkGraph::new(),
                ready,
            },
            transport: (),
        })
    }
}

impl<const ID: u8> settings::Resource for Plan<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, settings::errors::Claim> {
        let conns = self.mux.owners();
        let tasks = ready::task::owner::Capacity::new(conns.count().saturating_add(1));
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
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, settings::errors::Claim> {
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
    ) -> Result<Self, driver::storage::Exhausted> {
        let limits = arena.context().limits;
        let retained = limits.entries.get() as usize * limits.flight.get() as usize;
        let receive = driver.storage().allocator().try_budget(retained)?;
        Ok(Self {
            arena,
            receive,
            flush: Gate::new(),
        })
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
    work: WorkGraph,
    ready: ready::Slot<'d, route::KeyTag<ID>>,
}

impl<'d, const ID: u8, H, A> Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, A, owner::Owned, ()>
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
{
    pub fn attach<const TO: u8>(
        self,
        link: Provided<'d, ID, TO>,
    ) -> Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, A, owner::Owned, Provided<'d, ID, TO>>
    {
        Endpoint {
            input: (),
            mux: self.mux,
            app: self.app,
            transport: link,
        }
    }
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
        authority: &clients::Authority,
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
                authority,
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
    for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, ID>>,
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
        for<'h> pin::Pin<&'h mut DH>: stream::release::Sink<id::Handle<id::Driver<'d>, TO>>,
        for<'h, 'peer> pin::Pin<&'h mut DH>: crate::conn::wire::ingress::events::Sink<
                id::Handle<id::Driver<'d>, TO>,
                &'peer net::SocketAddr,
            >,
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
            if !source.mux.as_ref().has_output() {
                break;
            }
            let Some(vacant) = source.transport.arena.vacant() else {
                source.transport.flush.block();
                break;
            };
            let Some(credit) = quantum.credit() else {
                break;
            };
            let projection = source.mux.as_mut().project();
            let pending = &mut projection.state.outgoing.pending;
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
            let remaining_packets = *packets - count.get();
            let remaining_bytes = *bytes - flight.byte_len();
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
            let mut transfer =
                match vacant.try_insert(flight, resident as u32) {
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
            *packets = remaining_packets;
            *bytes = remaining_bytes;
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
    type Scope = std::convert::Infallible;
}

impl<'d, const ID: u8> Transport<'d, ID> for () {
    type Buffer = stream::RecvBuffer<'d, false>;
    type Input = ();
    type Scope = std::convert::Infallible;
}
