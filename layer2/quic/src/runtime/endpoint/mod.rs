use dope::core::{
    control::{Loan, Project},
    driver::{
        self,
        route::{self, Selection},
        schedule::{app, clock},
        settings::{self, claim, errors::Claim},
    },
    executor::{self, work::Cycle},
    io::datagram::payload::{self, Wire as _},
};
use dope::manifold::{
    app::creation,
    network::datagram::{Source, plan, socket},
};
use dope_sys::io::socket::route::selector::PrefixPlan;
use o3::{
    base::{Either, marker::ThreadBound, num::Epoch},
    buffer::{self, pool::borrowed::Frozen, storage::Tagged},
    mem::quota,
};
use std::{
    convert, marker,
    mem::{align_of, size_of},
    net, num, pin, time,
};

use crate::{
    conn::{
        id,
        life::{accept, status, tls::servers},
    },
    errors,
    proto::{cid::Rotation, datagram::Size},
    runtime::{
        Output,
        mux::{
            auth, builder, handler, manage,
            output::{
                Opening,
                quantum::{Quantum, Reservation},
            },
            router,
        },
        receive, routing,
    },
    stream::{self, release},
};
use router::routing::issuer;

pub mod client;
pub mod config;
mod control;
mod native;
pub mod owner;
pub(in crate::runtime) mod sealed;
pub mod server;
pub mod udp;
pub use control::{Control, sender::Sender};
pub use native::{Native, idle::Idle, run::Run, spec::Spec};

use crate::{Domains, Host, Seed};

type Family<T> = marker::PhantomData<fn() -> T>;

type Interest<'d, H, const ID: u8, B> =
    <H as handler::Handler<'d, ID, B, id::Driver<'d>>>::Writable;

type Split<'view, 'd, const ID: u8, H, B, M> = (
    <H as crate::runtime::Control<'d>>::View<'view>,
    &'view mut router::State<'d, M, <H as handler::Handler<'d, ID, B>>::Connection, ID, B>,
);

type Packet<U> = Tagged<<U as udp::Protocol>::Buffer, <U as udp::Protocol>::Receipt>;
type Wire<Q, U> = Either<Output, Either<Q, Packet<U>>>;
type SocketState<'d, const ID: u8, Q, U> = socket::State<'d, route::KeyTag<ID>, Wire<Q, U>>;

pub(in crate::runtime) struct Destination {
    pub(in crate::runtime) addr: net::SocketAddr,
    pub(in crate::runtime) opening: Option<Opening>,
    pub(in crate::runtime) _bound: ThreadBound,
}

const _: () = assert!(size_of::<Wire<Frozen<'static>, udp::Off>>() == 4 * size_of::<usize>());

/// Binding retains the selected receive storage, packet residency, and exact failure.
type Bound<'d, const ID: u8, H, R, A = Idle, M = owner::Owned, Q = Frozen<'d>, U = udp::Off> =
    Result<Host<'d, ID, H, <R as receive::Policy>::Buffer<'d>, A, M, Q, U>, BindError>;

type Prepared<'d, const ID: u8, H, R, M, Q, U> =
    Result<owner::Socket<'d, ID, H, <R as receive::Policy>::Buffer<'d>, M, Q, U>, BindError>;

/// Failure while validating an owned endpoint plan.
#[derive(Debug)]
pub enum PlanError {
    Config(config::Error),
    Connection(errors::Connect),
}

/// Failure while binding an already validated endpoint to one driver.
#[derive(Debug)]
pub enum BindError {
    Connection(errors::Connect),
    Mux(builder::Failure),
    Datagram(creation::Error),
    Framing {
        plan: Option<(PrefixPlan, num::NonZero<u16>)>,
        socket: Option<(PrefixPlan, num::NonZero<u16>)>,
    },
}

pub(in crate::runtime) trait Schedule<'d, const ID: u8> {
    type Cycle: Cycle;
    type Context;
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&mut Self>) -> &mut Self::Cycle;
    fn step(
        self: pin::Pin<&mut Self>,
        source: Self::Cycle,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        context: &mut Self::Context,
    ) -> quota::Admission<bool>;

    fn has_work(_: pin::Pin<&Self>) -> bool {
        false
    }
    fn commit<'q>(self: pin::Pin<&mut Self>, grant: Reservation<'q>) -> &'q Quantum {
        grant.commit()
    }

    fn drive_work(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        context: &mut Self::Context,
    ) {
        let mut scan = *self.as_mut().cursor();
        'drive: loop {
            for _ in 0..Self::Cycle::SLOTS {
                let source = scan;
                scan = scan.next();
                match self.as_mut().step(source, now, work, driver, context) {
                    quota::Admission::Item(stop) => {
                        *self.as_mut().cursor() = scan;
                        if stop {
                            return;
                        }
                        continue 'drive;
                    }
                    quota::Admission::Empty => {}
                    quota::Admission::Exhausted => return,
                }
            }
            return;
        }
    }
}

/// Validated, receive-typed resources for exactly one endpoint route.
#[must_use = "an endpoint plan must be consumed by one endpoint binding"]
pub struct Plan<const ID: u8, R: receive::Policy> {
    capacity: builder::Plan,
    layout: settings::Datagram,
    packet: Size,
    framing: Option<(PrefixPlan, num::NonZero<u16>)>,
    cid_rotation: Rotation,
    datagram: plan::Plan<route::KeyTag<ID>>,
    receive: Family<R>,
}

impl<const ID: u8, R: receive::Policy> Plan<ID, R> {
    pub fn new(config: config::Config) -> Result<Self, config::Error> {
        Self::build(config, config.outgoing_bytes_capacity, None)
    }

    pub fn for_socket(
        config: config::Config,
        socket: &impl routing::Socket,
    ) -> Result<Self, config::Error> {
        let framing = routing::framing(socket);
        let Some((prefix, _)) = framing else {
            return Self::new(config);
        };
        let bytes = config
            .outgoing_capacity
            .checked_mul(usize::from(prefix.extent().get()))
            .and_then(|extra| config.outgoing_bytes_capacity.checked_add(extra))
            .ok_or(config::Error::OutgoingPrefix {
                packets: config.outgoing_capacity,
                bytes: config.outgoing_bytes_capacity,
                prefix: prefix.extent(),
            })?;
        Self::build(config, bytes, framing)
    }

    fn build(
        config: config::Config,
        bytes: usize,
        framing: Option<(PrefixPlan, net::SocketAddr)>,
    ) -> Result<Self, config::Error> {
        let mut capacity =
            builder::Plan::try_new(config.max_conns, config.outgoing_capacity, bytes)
                .map_err(config::Error::Capacity)?;
        capacity.opening_lifetime = config.opening_lifetime;
        if config.outgoing_bytes_capacity < 1200 {
            return Err(config::Error::OutgoingBytes {
                got: config.outgoing_bytes_capacity,
                min: 1200,
            });
        }
        let buffers = settings::Buffers::try_from(config.packet_buffer_slots.max(2))
            .map_err(config::Error::Receive)?;
        let Some(packet) = Size::new(config.packet_buffer_bytes.into()) else {
            return Err(config::Error::PacketBytes {
                got: config.packet_buffer_bytes,
            });
        };
        let bytes = num::NonZero::<u16>::from(packet);
        let bytes = match framing {
            Some((prefix, address)) => address
                .try_extent(bytes.into(), usize::from(prefix.extent().get()))
                .map_err(config::Error::Extent)?,
            None => bytes,
        };
        let receive = settings::Datagram::new(buffers, payload::Len::from(bytes));
        let datagram =
            plan::Config::new(capacity.outgoing(), capacity.bytes(), capacity.outgoing())
                .map_err(config::Error::Datagram)?;
        let datagram = if <R::Buffer<'_> as receive::Input<'_>>::RETAINS {
            datagram.retain_slots(buffers.into_nonzero().into())
        } else {
            datagram
        };
        Ok(Self {
            capacity,
            packet,
            layout: receive,
            framing: framing.map(|(prefix, address)| (prefix, address.maximum())),
            cid_rotation: config.cid_rotation,
            datagram: plan::Plan::new(datagram),
            receive: marker::PhantomData,
        })
    }

    pub fn bind<'tls, 'pool: 'd, 'd, S, H>(
        self,
        socket: S,
        pool: &'tls servers::Pool<ID>,
        events: H,
        driver: &mut driver::Local<'d>,
        seed: Seed<'d, ID>,
        domains: &'d mut Domains,
    ) -> Bound<'d, ID, H, R, Idle, owner::Pooled<'tls, S::Route>, Frozen<'pool>>
    where
        S: routing::Socket + 'd,
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
    {
        let framing =
            routing::framing(&socket).map(|(prefix, address)| (prefix, address.maximum()));
        if self.framing != framing {
            return Err(BindError::Framing {
                plan: self.framing,
                socket: framing,
            });
        }
        let mut config = pool.authority().options().copy();
        config.cap_udp(self.packet);
        let routing::Parts(source, route) = socket.into_parts();
        let server = auth::PooledServer { config, pool };
        let socket = self.open::<H, owner::Pooled<'tls, S::Route>, _, _>(
            source,
            udp::Off,
            driver,
            route,
            Some(server),
            (seed, domains),
        )?;
        Ok(Endpoint::new(socket, events, Idle::new()))
    }

    fn open<'d, 'g: 'd, H, M, Q, U: udp::Protocol>(
        self,
        source: impl Into<Source<'g>>,
        udp: U,
        driver: &mut driver::Local<'d>,
        route: <M::Mode as auth::Mode<'d, ID>>::LocalRoute,
        server: Option<<M::Mode as auth::Mode<'d, ID>>::Server>,
        (seed, domains): (Seed<'d, ID>, &'d mut Domains),
    ) -> Prepared<'d, ID, H, R, M, Q, U>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        M: owner::Binding<'d, ID>,
        M::Mode: auth::Mode<'d, ID, Random = <id::Driver<'d> as issuer::Binding>::Authority>,
        Q: buffer::Residency + buffer::raw::Source,
        Wire<Q, U>: 'd,
    {
        let (state, server) =
            router::State::<'d, M::Mode, H::Connection, ID, R::Buffer<'d>>::try_new(
                self.capacity,
                driver,
                route,
                server,
            )
            .map_err(BindError::Mux)?;
        let rotation;
        Ok(owner::Socket {
            udp,
            state,
            server,
            datagram: {
                let datagram = self
                    .datagram
                    .prepare(driver, seed, Epoch::INITIAL, domains)
                    .map_err(BindError::Datagram)?;
                let now = driver.driver_ref().clock().now().into_raw();
                rotation = self.cid_rotation.schedule_at(now);
                datagram
                    .bind::<true>(source, driver)
                    .map_err(BindError::Datagram)?
            },
            rotation,
            packet: self.packet,
        })
    }
}

impl<const ID: u8, R: receive::Policy> settings::Resource for Plan<ID, R> {
    type Domains = Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        let slots = self.capacity.owners().into();
        let claim = self
            .datagram
            .claim()
            .receive(self.layout.receive().into())
            .schedule(settings::Schedule::new(slots, slots));
        needs.include(claim)
    }
}

pub trait Transport<'d, const ID: u8> {
    type Buffer: stream::Recv;
    type Input;
    type Scope: Selection;
}

pub struct Bundle<H, A, M, T>(Family<(H, A, M, T)>);

#[pin_project::pin_project(!Unpin)]
pub struct Endpoint<'d, const ID: u8, S>
where
    S: Spec<'d, ID>,
{
    #[pin]
    pub(in crate::runtime) input: <S::Link as Transport<'d, ID>>::Input,
    #[pin]
    pub(crate) mux:
        router::Router<'d, S::Handler, ID, S::Buffer, <S::Binding as owner::Binding<'d, ID>>::Mode>,
    pub(in crate::runtime) app: S::App,
    pub(crate) transport: S::Link,
}

impl<'d, const ID: u8, H, B, T, A, M> Endpoint<'d, ID, Bundle<H, A, M, T>>
where
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    pub fn handler<'v>(&'v self) -> &'v H
    where
        B: 'v,
    {
        self.mux.handler()
    }

    pub fn authority(&self) -> Result<&accept::Authority<ID>, manage::NoServer> {
        let server = self.mux.server.as_ref().ok_or(manage::NoServer)?;
        Ok(<M::Mode as auth::Mode<'d, ID>>::authority(
            &server.authority,
        ))
    }

    pub fn len(&self) -> usize {
        self.mux.state.table.registry.active as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn inspect(
        &self,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<(&H, &H::Connection, status::View<'_, 'd, ID, B>)> {
        let (app, conn) = self.mux.state.inspect(handle)?;
        Some((self.mux.handler(), app, conn))
    }

    pub fn deadline(&self, now: clock::Moment<'d>) -> Option<time::Instant> {
        self.mux.state.deadline(now)
    }

    pub fn is_sealed(&self) -> bool {
        self.mux.state.lifecycle.admission_closed
    }
    pub fn sole(&self) -> Option<id::Handle<id::Driver<'d>, ID>> {
        self.mux.state.sole()
    }

    pub(in crate::runtime) fn drain(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
    ) where
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
    {
        let mut mux = self.project().mux;
        while !mux.as_ref().is_done() {
            let Some(_permit) = work.permit() else { break };
            mux.as_mut().retire(now.into_raw());
        }
    }
}

const _: () = {
    type Fields = (
        builder::Plan,
        settings::Datagram,
        Size,
        Option<(PrefixPlan, num::NonZero<u16>)>,
        Rotation,
        plan::Config,
    );
    assert!(size_of::<Plan<0, receive::Copied>>() == size_of::<Fields>());
    assert!(align_of::<Plan<0, receive::Copied>>() == align_of::<Fields>());
    assert!(size_of::<Plan<0, receive::Copied>>() == size_of::<Plan<0, receive::Retained>>());
};

impl<'d, const ID: u8, H, B, T, A, M> Project<'d> for Endpoint<'d, ID, Bundle<H, A, M, T>>
where
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: receive::Storage<'d>,
    M: owner::Binding<'d, ID>,
    Self: executor::raw::App<'d, Access = Self>,
{
    type View<'step>
        = Control<'step, 'd, ID, Bundle<H, A, M, T>>
    where
        Self: 'step,
        'd: 'step;

    fn project<'step>(owner: Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Control {
            endpoint: owner.exclusive(),
        }
    }
}

impl<'d, const ID: u8, H, B, T, A, M> executor::raw::Layout<'d>
    for Endpoint<'d, ID, Bundle<H, A, M, T>>
where
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    type Scope = T::Scope;
    type ParkPlan = ();
}

impl<'d, const ID: u8> Transport<'d, ID> for () {
    type Buffer = stream::RecvBuffer<'d, false>;
    type Input = ();
    type Scope = convert::Infallible;
}

/// Failure to acquire the endpoint's single pooled-output position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    Full,
    Closed,
}
