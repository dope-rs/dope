use crate::wire::packet::long::retry;
use std::{marker, mem, net, num, pin};

use dope::core::executor::work::{Arbiter, Cycle};
use dope::{
    core::{
        driver::{
            self, route, schedule,
            settings::{self, claim, errors::Claim},
        },
        io::datagram::{Residency, payload},
    },
    manifold::{app::creation, network::datagram::plan},
};
use dope_sys::io::socket::route::selector::PrefixPlan;
use o3::{buffer, mem::quota};
pub use reactor::Native;
pub use run::Run;
use schedule::ready::task::owner::Capacity;
use settings::demands;

use crate::{
    conn::id,
    errors,
    proto::datagram::{Sealed, Size},
    runtime::{
        mux::{builder, handler, router},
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
pub(in crate::runtime) mod reactor;
mod run;

type Interest<'d, H, const ID: u8, B> =
    <H as handler::Handler<'d, ID, B, id::Driver<'d>>>::Writable;

/// QUIC send storage carried through the driver's generic datagram owner.
#[derive(Debug)]
pub enum Payload<Q> {
    Owned(Vec<u8>),
    Pooled(Q),
    Retry(retry::Suffix),
}

impl<Q: AsRef<[u8]>> AsRef<[u8]> for Payload<Q> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Owned(packet) => packet.as_ref(),
            Self::Pooled(packet) => packet.as_ref(),
            Self::Retry(packet) => packet.as_ref(),
        }
    }
}

impl<Q: buffer::Residency> buffer::Residency for Payload<Q> {
    fn resident(&self) -> usize {
        match self {
            Self::Owned(packet) => packet.resident(),
            Self::Pooled(packet) => packet.resident(),
            Self::Retry(packet) => packet.resident(),
        }
    }
}

const _: () = {
    assert!(size_of::<Payload<Sealed<'static>>>() == 4 * size_of::<usize>());
};

/// Binding retains the selected receive storage, packet residency, and exact failure.
type Bound<'d, const ID: u8, H, R, A = Idle, M = owner::Owned, Q = Sealed<'d>> = Result<
    Endpoint<
        'd,
        ID,
        H,
        <R as receive::Policy>::Buffer<'d>,
        A,
        M,
        Native<'d, ID, H, <R as receive::Policy>::Buffer<'d>, Q>,
    >,
    BindError,
>;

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

pub(in crate::runtime) trait Schedule<'d> {
    type Cycle: Cycle;
    type Context;
    const ROUTES: settings::Routes;

    fn cursor(self: pin::Pin<&Self>) -> Arbiter<Self::Cycle>;
    fn account(self: pin::Pin<&mut Self>, source: Self::Cycle);
    fn step(
        self: pin::Pin<&mut Self>,
        source: Self::Cycle,
        now: schedule::clock::Moment<'d>,
        work: schedule::app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        context: &mut Self::Context,
    ) -> quota::Admission<bool>;

    fn has_work(_: pin::Pin<&Self>) -> bool {
        false
    }
    fn accepted(self: pin::Pin<&mut Self>) {}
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

pub trait Transport<'d, const ID: u8> {
    type Buffer: stream::Recv;
    type Input;
    type Scope: driver::route::Selection;
}

#[pin_project::pin_project(!Unpin)]
pub struct Endpoint<
    'd,
    const ID: u8,
    H,
    B = Vec<u8>,
    A = Idle,
    M = owner::Owned,
    T = Native<'d, ID, H, B>,
> where
    B: crate::stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    #[pin]
    pub(in crate::runtime) input: T::Input,
    #[pin]
    pub(crate) mux: router::Router<'d, H, ID, B, M::Mode>,
    pub(in crate::runtime) app: A,
    pub(crate) transport: T,
}

impl<'d, const ID: u8, H, B, A, M, Q> Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
{
    pub fn new(socket: owner::Socket<'d, ID, H, B, M, Q>, handler: H, app: A) -> Self {
        let owner::Socket {
            datagram,
            rotation,
            packet,
            state,
            server,
            retry,
        } = socket;
        Self {
            input: datagram,
            mux: router::Router {
                state,
                server,
                retry,
                handler,
            },
            app,
            transport: Native {
                rotation,
                pooled: reactor::buffers::Pending::new(),
                flush: crate::runtime::mux::output::gate::Gate::new(),
                packet,
            },
        }
    }

    pub fn local_addr(&self) -> net::SocketAddr {
        self.input.local_addr()
    }

    #[doc(hidden)]
    pub fn residency(&self) -> Option<Residency> {
        self.input.residency()
    }
}

impl<'d, const ID: u8, H, B, T, A, M> Endpoint<'d, ID, H, B, A, M, T>
where
    B: crate::stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    pub fn handler(&self) -> &H {
        self.mux.handler()
    }

    pub(crate) fn has_ready(&self) -> bool {
        !self.mux.state.queues[crate::runtime::mux::APPLICATION_QUEUE].is_empty()
    }

    pub fn len(&self) -> usize {
        self.mux.active_conns()
    }
    pub(crate) fn domain(&self) -> id::Domain<id::Driver<'d>, ID> {
        self.mux.domain()
    }
    pub(crate) fn admission(&self) -> router::Admission {
        self.mux.admission()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn is_sealed(&self) -> bool {
        self.mux.is_sealed()
    }
    pub fn seal(self: pin::Pin<&mut Self>) {
        self.project().mux.seal();
    }
    pub fn sole(&self) -> Option<id::Handle<id::Driver<'d>, ID>> {
        self.mux.sole()
    }
    pub(crate) fn handler_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut H> {
        self.project().mux.handler_mut()
    }
}

impl<'d, const ID: u8, H, B, T, A, M> Endpoint<'d, ID, H, B, A, M, T>
where
    B: crate::stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
    for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    pub(in crate::runtime) fn begin(
        self: pin::Pin<&mut Self>,
        now: schedule::clock::Moment<'d>,
        work: schedule::app::Work<'_, 'd>,
    ) -> bool {
        if !self.as_ref().get_ref().mux.state.lifecycle.shutting_down {
            return true;
        }
        self.drain(now, work);
        false
    }

    pub(in crate::runtime) fn drain(
        self: pin::Pin<&mut Self>,
        now: schedule::clock::Moment<'d>,
        work: schedule::app::Work<'_, 'd>,
    ) {
        let mut mux = self.project().mux;
        while !mux.as_ref().is_done() {
            let Some(_permit) = work.permit() else { break };
            mux.as_mut().retire_one(now.into_raw());
        }
    }
}

impl<'d, const ID: u8, H, B, T, A, M> Endpoint<'d, ID, H, B, A, M, T>
where
    B: crate::stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    pub(in crate::runtime) fn drive_work(
        mut self: pin::Pin<&mut Self>,
        now: schedule::clock::Moment<'d>,
        work: schedule::app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        context: &mut <Self as Schedule<'d>>::Context,
    ) where
        Self: Schedule<'d>,
    {
        'drive: loop {
            let mut scan = self.as_ref().cursor();
            for _ in 0..<<Self as Schedule<'d>>::Cycle as Cycle>::SLOTS {
                let source = scan.take();
                match self.as_mut().step(source, now, work, driver, context) {
                    quota::Admission::Item(stop) => {
                        self.as_mut().account(source);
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
