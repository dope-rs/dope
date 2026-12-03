use dope::core::dope_sys::io::reactor::event::Report;
use dope::core::io::event::Dispatch;
use std::{borrow::Borrow, convert, marker, mem, net, num, ops::ControlFlow, pin, ptr, time};

use dope::core::{
    control::Control,
    driver::{
        self,
        life::{Install, Lifecycle, finish::Finish},
        result::SubmitCause,
        route::{self, Selection, Tag as _, kind},
        schedule::{self, app, clock},
        settings::{self, claim, demands, errors::Claim},
    },
    executor::{self, work::Cycle},
    io::{
        datagram::{ReceiveError, Residency, payload},
        event::Selected,
    },
};
use dope::manifold::{
    app::creation,
    network::datagram::{
        self, packet, plan, send,
        socket::{self, Complete as _, Step},
    },
};
use dope_sys::io::socket::route::selector::PrefixPlan;
use o3::{
    buffer,
    mem::{quota, slot},
};
use schedule::ready::task::owner::Capacity;

use crate::{
    conn::{id, life::status, wire::ingress::events},
    errors,
    proto::{
        cid,
        datagram::{Sealed, Size},
    },
    runtime::{
        mux::{
            auth, builder, handler,
            output::{
                gate::Gate,
                quantum::{Quantum, Reservation},
            },
            router,
        },
        receive::{self, Storage},
        routing,
    },
    stream::{self, release},
    wire::packet::long::retry,
};
use handler::writable;
use reactor::{Net, buffers};
use router::routing::issuer;
pub use run::Run;

pub mod client;
pub mod config;
pub mod control;
pub mod owner;
pub mod raw;
pub(in crate::runtime) mod reactor;
mod run;
pub mod server;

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
    work: Net,
}

impl Idle {
    fn new() -> Self {
        Self { work: Net::FIRST }
    }
}

pub(in crate::runtime) trait Schedule<'d> {
    type Cycle: Cycle;
    type Context;
    const ROUTES: settings::Routes;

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
        Ok(Self::from(config.validated(None)?))
    }

    /// Reserves the outer datagram extent selected by this socket's routing plan.
    pub fn routed(
        config: config::Config,
        binding: &routing::Binding<'_>,
    ) -> Result<Self, config::Error> {
        Ok(Self::from(config.validated(binding.framing())?))
    }

    /// Reserves return-ticket storage for one unsharded native UDP socket.
    pub fn single(
        config: config::Config,
        binding: &routing::Single,
    ) -> Result<Self, config::Error> {
        Ok(Self::from(config.validated(Some(binding.framing()))?))
    }

    fn from(value: config::Validation) -> Self {
        let (config, datagram) = value.into_parts();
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
    type Scope: Selection;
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
    B: stream::Recv,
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
                pooled: buffers::Pending::new(),
                flush: Gate::new(),
                packet,
            },
        }
    }

    pub fn local_addr(&self) -> net::SocketAddr {
        self.input.local_addr()
    }

    #[doc(hidden)]
    pub fn residency(&self) -> Option<Residency> {
        self.input.retainer().residency()
    }
}

impl<'d, const ID: u8, H, B, T, A, M> Endpoint<'d, ID, H, B, A, M, T>
where
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    pub fn handler(&self) -> &H {
        self.mux.handler()
    }

    pub fn len(&self) -> usize {
        self.mux.active_conns()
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
        match self.mux.schedule(now.into_raw()) {
            ControlFlow::Break(at) => Some(at),
            ControlFlow::Continue(at) => at,
        }
    }

    pub fn is_sealed(&self) -> bool {
        self.mux.is_sealed()
    }
    pub fn sole(&self) -> Option<id::Handle<id::Driver<'d>, ID>> {
        self.mux.sole()
    }
}

impl<'d, const ID: u8, H, B, T, A, M> Endpoint<'d, ID, H, B, A, M, T>
where
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
    for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    pub(in crate::runtime) fn drain(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
    ) {
        let mut mux = self.project().mux;
        while !mux.as_ref().is_done() {
            let Some(_permit) = work.permit() else { break };
            mux.as_mut().retire(now.into_raw());
        }
    }
}

impl<'d, const ID: u8, H, B, T, A, M> Endpoint<'d, ID, H, B, A, M, T>
where
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    pub(in crate::runtime) fn drive_work(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        context: &mut <Self as Schedule<'d>>::Context,
    ) where
        Self: Schedule<'d>,
    {
        'drive: loop {
            let mut scan = *self.as_mut().cursor();
            for _ in 0..<<Self as Schedule<'d>>::Cycle as Cycle>::SLOTS {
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

pub struct Native<'d, const ID: u8, H, B = Vec<u8>, Q = Sealed<'d>>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    rotation: cid::Schedule,
    pooled: buffers::Pending<Q, Interest<'d, H, ID, B>>,
    flush: Gate,
    pub(crate) packet: Size,
}

impl<'d, const ID: u8, H, B, Q> Transport<'d, ID> for Native<'d, ID, H, B, Q>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    type Buffer = B;
    type Input = socket::raw::State<'d, route::KeyTag<ID>, Payload<Q>>;
    type Scope = marker::PhantomData<route::KeyTag<ID>>;
}

impl<'d, const ID: u8, H, B, Q> Native<'d, ID, H, B, Q>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    fn stop<M>(&mut self, mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>)
    where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
    {
        self.rotation.seal();
        self.pooled.clear();
        H::clear(mux.as_mut().handler_mut());
        mux.shutdown();
    }

    fn packet<'turn, M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        received: Result<(net::SocketAddr, packet::Packet<'turn, 'd>), ReceiveError>,
        socket: pin::Pin<&mut socket::raw::State<'d, route::KeyTag<ID>, Payload<Q>>>,
        now: clock::Moment<'d>,
    ) where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        B: Storage<'d>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
    {
        let (addr, packet) = match received {
            Ok(packet) => packet,
            Err(error) => {
                let endpoint = mux.as_ref().get_ref().state.domain();
                let handler = mux.as_mut().handler_mut();
                if H::SOCKET {
                    H::receive_error(handler, endpoint, error);
                }
                if matches!(error, ReceiveError::Submit(error)
                    if error.cause() == SubmitCause::IdentityExhausted)
                    && !mux.state.lifecycle.shutting_down
                {
                    self.stop(mux);
                }
                return;
            }
        };
        let keep = socket.as_ref().retainer();
        mux.receive(now, addr, packet, keep);
    }
}

impl<'d, H, const ID: u8, B, A, M, Q> Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    fn output(
        mut self: pin::Pin<&mut Self>,
        work: app::Work<'_, 'd>,
        quantum: &mut Quantum,
    ) -> quota::Admission<bool>
    where
        Self: Schedule<'d>,
    {
        let mut host = self.as_mut().project();
        let mut socket = host.input.as_mut();
        let mut mux = host.mux.as_mut();
        let output = (host.transport.pooled.is_some() || !mux.state.outgoing.pending.is_empty())
            && host.transport.flush.is_open();
        if !output {
            return quota::Admission::Empty;
        }
        let Some(permit) = work.permit() else {
            return quota::Admission::Exhausted;
        };
        let endpoint = mux.as_ref().get_ref().state.domain();
        let mut this = mux.as_mut().project();
        let outgoing = &mut this.state.outgoing;
        let error = 'send: {
            let Some(credit) = quantum.credit() else {
                return quota::Admission::Item(true);
            };
            let owner;
            let addr;
            let bytes;
            let shape;
            let grant;
            if let Some(((target, pending), slot)) = host.transport.pooled.take() {
                grant = credit.one();
                addr = target;
                bytes = pending.as_ref().len();
                shape = handler::Shape::Plain;
                owner = match socket.as_mut().queue_to(pending, addr) {
                    Ok(owner) => owner,
                    Err(rejected) => {
                        let (pending, error) = rejected.into_parts();
                        slot.restore((addr, pending));
                        host.transport.flush.block();
                        break 'send error;
                    }
                };
                if slot.accepted() == writable::Receipt::Ready {
                    H::writable(this.handler.as_mut());
                }
            } else {
                let pending = &mut outgoing.pending;
                let Some(front) = pending.flights.front_entry() else {
                    return quota::Admission::Item(false);
                };
                let count = front.get().packet_count();
                let Some(reserved) = credit.try_reserve(count) else {
                    return quota::Admission::Item(true);
                };
                grant = reserved;
                let (flight, vacant) = front.take();
                addr = flight.addr();
                bytes = flight.byte_len();
                shape = match flight.segment_size() {
                    None => handler::Shape::Plain,
                    Some(size) => handler::Shape::Segmented {
                        segment_size: size,
                        datagrams: count,
                    },
                };
                let packets = pending.packets - count.get();
                let left = pending.bytes - bytes;
                owner = match flight.send(socket.as_mut()) {
                    Ok(owner) => owner,
                    Err((flight, error)) => {
                        vacant.push_front(flight);
                        host.transport.flush.block();
                        break 'send error;
                    }
                };
                pending.packets = packets;
                pending.bytes = left;
            }
            if H::SOCKET {
                H::accepted(this.handler.as_mut(), endpoint, owner, addr, bytes, shape);
            }
            drop(permit);
            return quota::Admission::Item(
                <Self as Schedule<'d>>::commit(self, grant).is_exhausted(),
            );
        };
        match error {
            datagram::RejectCause::QueueFull => return quota::Admission::Item(false),
            datagram::RejectCause::Resident { required, .. }
                if required.get() <= outgoing.bytes_capacity =>
            {
                return quota::Admission::Item(false);
            }
            _ => {}
        }
        if H::SOCKET {
            H::rejected(this.handler.as_mut(), endpoint, error);
        }
        let this = self.project();
        this.transport.stop(this.mux);
        quota::Admission::Item(true)
    }

    fn drive_native(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        Self: Schedule<'d, Context = Quantum>,
    {
        if self.as_ref().get_ref().mux.state.lifecycle.shutting_down {
            self.drain(now, work);
            return;
        }
        self.as_mut().project().transport.flush.open();
        self.drive_work(now, work, driver, &mut Quantum::new());
    }
}

impl<'d, const ID: u8, H, B, M, Q> Schedule<'d>
    for Endpoint<'d, ID, H, B, Idle, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    type Cycle = Net;
    type Context = Quantum;
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&mut Self>) -> &mut Net {
        &mut self.project().app.work
    }
    fn step(
        mut self: pin::Pin<&mut Self>,
        source: Net,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
        quantum: &mut Quantum,
    ) -> quota::Admission<bool> {
        match source {
            Net::Output => self.as_mut().output(work, quantum),
            Net::Transport => self.project().mux.transport(now, work),
        }
    }
}

impl<'d, 'pool, H, const ID: u8, B, A, M>
    Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Sealed<'pool>>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    M: owner::Binding<'d, ID>,
{
    pub(crate) fn try_sender<'a>(
        self: pin::Pin<&'a mut Self>,
        now: time::Instant,
    ) -> Result<control::Sender<'a, 'd, 'pool, ID, H, B, M::Mode>, control::SendError> {
        let host = self.project();
        if host.mux.state.lifecycle.shutting_down {
            return Err(control::SendError::Closed);
        }
        let slot = host
            .transport
            .pooled
            .vacant()
            .ok_or(control::SendError::Full)?;
        Ok(control::Sender {
            slot,
            mux: host.mux,
            now,
        })
    }
}

impl<'d, const ID: u8, H, B, T, A, M> executor::raw::Layout<'d> for Endpoint<'d, ID, H, B, A, M, T>
where
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    type Scope = T::Scope;
    type ParkPlan = ();
}

impl<'d, const ID: u8, H, B, A, M, Q> Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    unsafe fn drive_socket(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        Self: Schedule<'d, Context = Quantum>,
    {
        let now = driver.driver_ref().clock().now();
        if !self.as_ref().project_ref().input.sender().is_accepting() {
            {
                let mut this = self.as_mut().project();
                while let Some((owner, outcome, done)) =
                    this.input.as_mut().sender_mut().retire(turn.maint())
                {
                    this.transport.settle(
                        this.mux.as_mut(),
                        send::Owner::Queued(owner),
                        outcome,
                        done,
                        now,
                    );
                }
            }
            self.as_mut()
                .drive_native(now, turn.app(), driver.context());
            self.project().input.receive().retry_stop(&mut *driver);
            return;
        }
        for step in self.as_mut().project().input.steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    self.as_mut()
                        .drive_native(now, turn.app(), driver.context());
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: this installed root retains the exact socket through finish.
                    unsafe { self.as_mut().project().input.arm(turn.app(), &mut *driver) }
                }
                Step::Send => loop {
                    let mut this = self.as_mut().project();
                    // SAFETY: every submitted payload remains owned until completion or finish.
                    match unsafe { this.input.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(sent)) => {
                            if H::SOCKET {
                                let mux = this.mux.project();
                                let domain = mux.state.domain();
                                H::transferred(mux.handler, domain, sent.queued(), sent.flight());
                            }
                        }
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                let this = self.project();
                this.transport
                    .packet(this.mux, Err(ReceiveError::Submit(error)), this.input, now);
                return;
            }
        }
    }
}

// SAFETY: the native input, router, and tail retain their exact pinned root until retirement.
unsafe impl<'d, const ID: u8, H, B, A, M, Q: buffer::Residency + buffer::raw::Source>
    executor::raw::App<'d> for Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Self: Schedule<'d, Context = Quantum>,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();
    const WAKE_ROUTES: settings::Routes = <Self as Schedule<'d>>::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: both passes retain this exact installed root and the same turn.
        unsafe { owner.as_mut().drive_socket(turn.reborrow(), &mut *driver) };
        let now = driver.driver_ref().clock().now().into_raw();
        let started = {
            let mut host = owner.as_mut().project();
            host.mux
                .as_mut()
                .project()
                .state
                .rotate(&mut host.transport.rotation, now)
        };
        if started != 0 {
            // SAFETY: CID maintenance leaves the same socket and storage pinned.
            unsafe { owner.drive_socket(turn, &mut *driver) };
        }
    }

    fn shutdown(
        owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let mut this = owner.project();
        let now = driver.driver_ref().clock().now();
        this.input.as_mut().stop(&mut *driver);
        this.transport.stop(this.mux.as_mut());
        while let Some((owner, outcome, done)) =
            this.input.as_mut().sender_mut().retire(turn.maint())
        {
            this.transport.settle(
                this.mux.as_mut(),
                send::Owner::Queued(owner),
                outcome,
                done,
                now,
            );
        }
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = owner.project_ref();
        let socket = this.input.progress(&view.regions().0, state.as_deref_mut());
        let state = {
            let this = owner.project_ref();
            if this.mux.state.lifecycle.shutting_down {
                if this.mux.is_done() {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            } else {
                let writable = this.mux.handler().has_writable();
                let output = (this.transport.pooled.is_some()
                    || !this.mux.state.outgoing.pending.is_empty())
                    && this.transport.flush.is_open();
                let now = view.clock().now();
                let native = this.mux.as_ref().schedule(now.into_raw());
                let app = <Self as Schedule<'d>>::has_work(owner);
                if writable || output || native.is_break() || app {
                    ControlFlow::Break(())
                } else {
                    if socket.is_continue()
                        && let Some(waits) = state
                    {
                        if let ControlFlow::Continue(Some(at)) = native {
                            waits.until(now.deadline_at(at));
                        }
                        if let Some(until) = this.transport.rotation.deadline() {
                            waits.until(view.clock().deadline_at(until));
                        }
                    }
                    ControlFlow::Continue(())
                }
            }
        };
        socket?;
        state
    }

    fn install(owner: pin::Pin<&mut Self>, _: Install<'_, 'd>) {
        owner.project().mux.opened();
    }

    unsafe fn activate<'a, 'driver, 'turn>(
        owner: pin::Pin<&'a mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if target.route() != route::KeyTag::<ID>::ROUTE {
            return ControlFlow::Continue(());
        }
        owner.project().input.receive().resume();
        ControlFlow::Break(())
    }

    fn dispatch<'event>(
        owner: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.project();
        let received = match event.select() {
            Selected::RecvData(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvEof(member) => {
                member.complete::<true>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvCancelled(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvExhausted(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvStarved(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvFailed(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::SendOwned(member) => {
                let owner = member.operation();
                if let Some((outcome, done)) = this.input.settle(member)? {
                    this.transport.settle(
                        this.mux.as_mut(),
                        send::Owner::Flight(owner),
                        outcome,
                        done,
                        now,
                    );
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(packet) = received {
            this.transport.packet(this.mux, packet, this.input, now);
        }
        ControlFlow::Continue(())
    }

    fn finish(
        owner: pin::Pin<&mut Self>,
        _: Install<'_, 'd>,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let mut this = owner.project();
        this.transport.rotation.seal();
        this.mux.as_mut().finish(proof);
        if proof.is_forced() || !this.input.sender().is_empty() {
            let mut sends = this.input.as_mut().sender_mut().finish(proof);
            let at = proof.clock().now();
            while let Some((owner, outcome, done)) = sends.next() {
                this.transport
                    .settle(this.mux.as_mut(), owner, outcome, done, at);
            }
        }
        this.input.as_mut().receive().finish(proof);
        let resident = this.input.retainer().residency();
        this.mux.as_mut().finalized(resident);
        this.mux.finish(proof);
    }
}

// SAFETY: the private view retains this exact installed root and grants no replacement authority.
unsafe impl<'d, const ID: u8, H, B, T, A, M> Control<'d> for Endpoint<'d, ID, H, B, A, M, T>
where
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Self: executor::raw::App<'d>,
{
    type View<'step>
        = control::Control<'step, 'd, ID, H, B, A, M, T>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        control::Control { endpoint: owner }
    }
}

impl<'d, const ID: u8, H, B, Q> Native<'d, ID, H, B, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    Q: buffer::Residency + buffer::raw::Source,
{
    fn settle<M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        owner: send::Owner<'d, route::KeyTag<ID>>,
        outcome: send::Outcome,
        done: slot::Occupied<'_, send::Payload<Payload<Q>>>,
        now: clock::Moment<'d>,
    ) where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
    {
        let failed = matches!(&outcome, send::Outcome::Submit(error)
            if error.cause() == SubmitCause::IdentityExhausted);
        let gso_fail = matches!(&outcome, send::Outcome::GsoFailed(_));
        if H::SOCKET {
            let domain = mux.as_ref().get_ref().state.domain();
            let handler = mux.as_mut().handler_mut();
            H::settled(
                handler,
                domain,
                owner,
                done.destination,
                &outcome,
                done.as_ref(),
                now,
            );
        }
        'reclaim: {
            let value: &Payload<Q> = Borrow::borrow(&done.value);
            let mut packet = match value {
                Payload::Owned(bytes) => {
                    // SAFETY: read the active owner while this loan is valid; the next
                    // infallible transition disarms its old destructor before any observation.
                    let bytes = unsafe { ptr::read(bytes) };
                    let _ = done.into_uninit();
                    bytes
                }
                Payload::Retry(suffix) => {
                    // SAFETY: read the active owner before ending this loan; no observer
                    // or fallible operation can run before its old destructor is disarmed.
                    let suffix = unsafe { ptr::read(suffix) };
                    let _ = done.into_uninit();
                    suffix.into_storage()
                }
                Payload::Pooled(_) => {
                    drop(done);
                    break 'reclaim;
                }
            };
            let state = mux.as_mut().project().state;
            if gso_fail {
                for (position, epoch, path) in raw::participants(&mut packet) {
                    let Some(row) = state.table.entries.get_mut((position.get() - 1) as usize)
                    else {
                        continue;
                    };
                    if !row.value.metadata().matches(epoch) {
                        continue;
                    }
                    let Some(slot) = row.value.get_mut() else {
                        continue;
                    };
                    slot.reject_gso(path);
                }
            }
            state.outgoing.cache.recycle(packet);
        }
        if failed && !mux.state.lifecycle.shutting_down {
            self.stop(mux);
        }
    }
}

impl<const ID: u8, R: receive::Policy> Plan<ID, R> {
    fn open<'d, 'g: 'd, H, M, Q>(
        self,
        source: datagram::Source<'g>,
        driver: &mut driver::Local<'d>,
        route: <M::Mode as auth::Mode<'d, ID>>::LocalRoute,
        server: Option<<M::Mode as auth::Mode<'d, ID>>::Server>,
    ) -> Result<owner::Socket<'d, ID, H, R::Buffer<'d>, M, Q>, BindError>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        M: owner::Binding<'d, ID>,
        M::Mode: auth::Mode<'d, ID, Random = <id::Driver<'d> as issuer::Binding>::Authority>,
        Q: buffer::Residency + buffer::raw::Source,
    {
        let Self {
            config, datagram, ..
        } = self;
        let (state, retry) =
            router::State::<'d, M::Mode, H::Connection, ID, R::Buffer<'d>>::try_new(
                config.capacity(),
                driver,
                route,
                server.as_ref(),
            )
            .map_err(BindError::Mux)?;
        let rotation;
        Ok(owner::Socket {
            state,
            server,
            retry,
            datagram: {
                let datagram = datagram.prepare(driver).map_err(BindError::Datagram)?;
                let now = driver.driver_ref().clock().now().into_raw();
                rotation = config.cid_rotation().schedule_at(now);
                datagram.open(source, driver).map_err(BindError::Datagram)?
            },
            rotation,
            packet: config.packet(),
        })
    }
}

impl<'d, const ID: u8> Transport<'d, ID> for () {
    type Buffer = stream::RecvBuffer<'d, false>;
    type Input = ();
    type Scope = convert::Infallible;
}
