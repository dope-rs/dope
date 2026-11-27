use crate::wire::packet::long::retry;
use std::{marker, mem, net, num, pin};

use dope::{
    core::{
        driver::{
            self, route, schedule,
            settings::{self, claim, errors::Claim},
        },
        io::datagram::{Residency, payload},
    },
    manifold::{
        app::creation,
        network::datagram::{self, plan},
    },
};
use dope_sys::io::socket::route::selector::PrefixPlan;
use o3::buffer;
pub use run::Run;
use schedule::ready::task::owner::Capacity;
use settings::demands;

use crate::{
    conn::{
        id,
        life::{options, status},
    },
    errors,
    proto::datagram::{Sealed, Size},
    runtime::{
        mux::{
            builder,
            handler::{
                self,
                hook::{
                    set::Dispatch,
                    wire::{cert, packet, udp},
                    writable,
                },
            },
            protocol, router,
        },
        receive::{self, Storage},
        routing,
    },
    stream,
};

pub mod client;
pub mod config;
pub mod owner;
pub mod raw;
pub mod server;

pub mod control;
pub mod reactor;
mod run;

type Interest<'d, H, const ID: u8, B> =
    <<<H as handler::Handler<'d, ID, B, id::Driver<'d>>>::Events as Dispatch<
        'd,
        H,
        ID,
        B,
        id::Driver<'d>,
    >>::Writable as writable::Mode<'d, H, ID, B, id::Driver<'d>>>::Interest;

type Udp<'d, H, const ID: u8, B> =
    <<H as handler::Handler<'d, ID, B, id::Driver<'d>>>::Events as Dispatch<
        'd,
        H,
        ID,
        B,
        id::Driver<'d>,
    >>::Udp;

type Input<'d, H, const ID: u8, B> = <Udp<'d, H, ID, B> as udp::Storage>::State<'d, ID>;

/// QUIC send storage carried through the driver's generic datagram owner.
#[derive(Debug)]
pub enum Payload<Q> {
    Pooled(Q),
    Retry(retry::Suffix),
}

impl<Q: AsRef<[u8]>> AsRef<[u8]> for Payload<Q> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Pooled(packet) => packet.as_ref(),
            Self::Retry(packet) => packet.as_ref(),
        }
    }
}

impl<Q: buffer::Residency> buffer::Residency for Payload<Q> {
    fn resident(&self) -> usize {
        match self {
            Self::Pooled(packet) => packet.resident(),
            Self::Retry(packet) => packet.resident(),
        }
    }
}

const _: () = {
    assert!(size_of::<Payload<Sealed<'static>>>() == 4 * size_of::<usize>());
    assert!(
        size_of::<datagram::send::Payload<'static, 'static, Payload<Sealed<'static>>>>()
            == 4 * size_of::<usize>()
    );
};

/// Binding retains the selected receive storage, packet residency, and exact failure.
type Bound<'d, const ID: u8, H, R, A = Idle, M = owner::Owned, Q = Sealed<'d>> =
    Result<Endpoint<'d, ID, H, <R as receive::Policy>::Buffer<'d>, A, M, Q>, BindError>;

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
    Input(o3::alloc::Error),
    Framing {
        plan: Option<(PrefixPlan, num::NonZero<u16>)>,
        socket: Option<(PrefixPlan, num::NonZero<u16>)>,
    },
}

/// Endpoint execution with no app scheduler.
pub struct Idle {
    work: reactor::NetGraph,
}

impl Idle {
    fn new() -> Self {
        Self {
            work: reactor::NetGraph::new(),
        }
    }
}

pub trait Schedule<'d, const ID: u8, Q: buffer::Residency + buffer::raw::Source> {
    fn drive(
        self: pin::Pin<&mut Self>,
        socket: pin::Pin<&mut datagram::Socket<'d, route::KeyTag<ID>, Payload<Q>>>,
        now: schedule::clock::Moment<'d>,
        work: schedule::app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    );

    fn has_work(_: pin::Pin<&Self>) -> bool {
        false
    }
}

/// Validated, receive-typed resources for exactly one endpoint route.
#[must_use = "an endpoint plan must be consumed by one endpoint binding"]
pub struct Plan<const ID: u8, R: receive::Policy> {
    config: config::Validated,
    datagram: plan::Plan<route::KeyTag<ID>>,
    receive: marker::PhantomData<fn() -> R>,
}

impl<const ID: u8, R: receive::Policy> Plan<ID, R> {
    pub fn new(config: config::Config) -> Result<Self, config::Error> {
        Ok(Self::from_validated(config.validated(None)?))
    }

    /// Reserves the outer datagram extent selected by this socket's routing plan.
    pub fn routed(
        config: config::Config,
        binding: &routing::Binding<'_>,
    ) -> Result<Self, config::Error> {
        Ok(Self::from_validated(config.validated(binding.framing())?))
    }

    /// Reserves return-ticket storage for one unsharded native UDP socket.
    pub fn single(
        config: config::Config,
        binding: &routing::Single,
    ) -> Result<Self, config::Error> {
        Ok(Self::from_validated(
            config.validated(Some(binding.framing()))?,
        ))
    }

    fn from_validated(validation: config::Validation) -> Self {
        let (config, datagram) = validation.into_parts();
        let datagram = if <R::Buffer<'_> as Storage<'_>>::RETAINS {
            datagram.retain_slots(config.receive().receive().buffers().into_nonzero().into())
        } else {
            datagram
        };
        let datagram = plan::Plan::new(datagram);
        Self {
            config,
            datagram,
            receive: marker::PhantomData,
        }
    }

    pub const fn len(&self) -> usize {
        self.config.connections()
    }

    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    const fn owners(&self) -> Capacity {
        self.config.capacity().owners()
    }

    const fn mux(&self) -> builder::Plan {
        self.config.capacity()
    }

    pub(crate) const fn packet(&self) -> Size {
        self.config.packet()
    }

    fn admit(&self, framing: Option<(PrefixPlan, net::SocketAddr)>) -> Result<(), BindError> {
        let framing = framing.map(|(prefix, address)| (prefix, payload::maximum(address)));
        if self.config.framing() != framing {
            return Err(BindError::Framing {
                plan: self.config.framing(),
                socket: framing,
            });
        }
        Ok(())
    }

    fn open<'d, 'g: 'd, H, M, Q>(
        self,
        source: datagram::Source<'g>,
        driver: &mut driver::Local<'d>,
        state: router::State<'d, M::Mode, H::Connection, ID, R::Buffer<'d>>,
    ) -> Result<owner::Socket<'d, ID, H, R::Buffer<'d>, M, Q>, BindError>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        M: owner::Binding<'d, ID>,
        Q: buffer::Residency + buffer::raw::Source,
    {
        let Self {
            config, datagram, ..
        } = self;
        let datagram = datagram.prepare(driver).map_err(BindError::Datagram)?;
        let now = driver.driver_ref().clock().now().into_raw();
        let rotation = config.cid_rotation().schedule_at(now);
        let input = <Udp<'d, H, ID, R::Buffer<'d>> as udp::Storage>::create::<ID>()
            .map_err(BindError::Input)?;
        let datagram = datagram.open(source, driver).map_err(BindError::Datagram)?;
        Ok(owner::Socket {
            datagram,
            input,
            rotation,
            packet: config.packet(),
            state,
        })
    }
}

impl<const ID: u8, R: receive::Policy> settings::Resource for Plan<ID, R> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, Claim> {
        let slots = self.owners().into();
        let claim = self
            .datagram
            .claim()
            .receive(self.config.receive().into())
            .schedule(demands::Schedule::new(slots, slots));
        needs.include(claim)
    }
}

/// A driver-bound endpoint retaining the pool lifetime of queued packets.
#[pin_project::pin_project]
pub struct Endpoint<
    'd,
    const ID: u8,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv = Vec<u8>,
    A = Idle,
    M = owner::Owned,
    Q: buffer::Residency + buffer::raw::Source = Sealed<'d>,
> where
    M: owner::Binding<'d, ID>,
{
    #[pin]
    pub(in crate::runtime::endpoint) socket: datagram::Socket<'d, route::KeyTag<ID>, Payload<Q>>,
    #[pin]
    pub(in crate::runtime::endpoint) engine: reactor::Engine<'d, H, ID, B, A, M::Mode, Q>,
    pub(in crate::runtime::endpoint) packet: Size,
}

impl<'d, const ID: u8, H, B, A, M, Q: buffer::Residency + buffer::raw::Source>
    Endpoint<'d, ID, H, B, A, M, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
{
    pub fn new(socket: owner::Socket<'d, ID, H, B, M, Q>, handler: H, app: A) -> Self
    where
        reactor::Engine<'d, H, ID, B, A, M::Mode, Q>: Schedule<'d, ID, Q>,
        H: cert::Sink<ID, id::Driver<'d>>,
        <H::Events as Dispatch<'d, H, ID, B, id::Driver<'d>>>::Packet:
            packet::Mode<'d, H, ID, B, id::Driver<'d>, Output = ()>,
    {
        let owner::Socket {
            datagram,
            input,
            rotation,
            packet,
            state,
        } = socket;
        let mux = router::Router { state, handler };
        let engine = reactor::Engine::new(mux, app, rotation, input);
        Self {
            socket: datagram,
            engine,
            packet,
        }
    }

    pub fn local_addr(&self) -> net::SocketAddr {
        self.socket.local_addr()
    }

    #[doc(hidden)]
    pub fn residency(&self) -> Option<Residency> {
        self.socket.residency()
    }

    pub fn handler(&self) -> &H {
        self.engine.mux.handler()
    }

    pub(crate) fn has_ready(&self) -> bool {
        crate::runtime::mux::app::has_ready(&self.engine.mux)
    }

    pub fn len(&self) -> usize {
        self.engine.mux.active_conns()
    }

    pub(crate) fn domain(&self) -> id::Domain<id::Driver<'d>, ID> {
        self.engine.mux.domain()
    }

    pub(crate) fn admission(&self) -> router::Admission {
        self.engine.mux.admission()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn protocol(
        self: pin::Pin<&mut Self>,
    ) -> protocol::Io<'_, '_, 'd, H, ID, B, M::Mode> {
        protocol::Io::new(self.project().engine.mux_mut())
    }

    pub(crate) fn dial<'a>(
        self: pin::Pin<&'a mut Self>,
        config: &mut options::Options,
    ) -> protocol::Io<'a, 'a, 'd, H, ID, B, M::Mode> {
        config.cap_udp(self.packet);
        self.protocol()
    }

    pub fn is_sealed(&self) -> bool {
        self.engine.mux.is_sealed()
    }

    pub fn seal(self: pin::Pin<&mut Self>) {
        self.project().engine.mux_mut().seal();
    }

    pub fn sole(&self) -> Option<id::Handle<id::Driver<'d>, ID>> {
        self.engine.mux.sole()
    }

    pub(crate) fn conn<'a>(
        &'a self,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<status::Inspection<'a, 'd, ID, B>> {
        let conn = self.engine.mux.conn(handle)?;
        Some(conn.inspection())
    }

    pub fn inspect<R>(
        &self,
        handle: id::Handle<id::Driver<'d>, ID>,
        read: impl for<'scope> FnOnce(
            &'scope H,
            &'scope H::Connection,
            status::Inspection<'scope, 'd, ID, B>,
        ) -> R,
    ) -> Option<R> {
        self.engine.mux.inspect(handle, |handler, app, conn| {
            read(handler, app, conn.inspection())
        })
    }

    pub(crate) fn handler_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut H> {
        self.project().engine.handler_mut()
    }
}

const _: () = {
    assert!(
        mem::size_of::<Plan<0, receive::Copied>>()
            == mem::size_of::<(config::Validated, plan::Plan<route::KeyTag<0>>)>()
    );
    assert!(
        mem::align_of::<Plan<0, receive::Copied>>()
            == mem::align_of::<(config::Validated, plan::Plan<route::KeyTag<0>>)>()
    );
    assert!(mem::size_of::<Plan<0, receive::Copied>>() == mem::size_of::<config::Validation>());
    assert!(
        mem::size_of::<Plan<0, receive::Copied>>() == mem::size_of::<Plan<0, receive::Retained>>()
    );
};
