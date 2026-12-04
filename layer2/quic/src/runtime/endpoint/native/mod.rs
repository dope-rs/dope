use dope::core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self,
        life::Lifecycle,
        result::SubmitCause,
        route,
        schedule::{self, app::Work, clock, maint},
    },
    io::datagram::{ReceiveError, Residency},
};
use dope::manifold::network::datagram::{
    RejectCause, packet, send,
    socket::{self, Step},
};
use o3::{
    buffer,
    mem::{quota, slot},
};
use std::{borrow::Borrow, marker, net, pin, ptr};

use crate::{
    conn::{
        id,
        life::{options, tls::clients},
        wire::ingress::events,
    },
    errors,
    proto::{
        cid,
        datagram::{Sealed, Size},
    },
    runtime::{
        endpoint::{self, Endpoint, Interest, Payload, Schedule, Transport, owner, udp},
        mux::{
            auth,
            handler::{self, Observe, SocketEvent, writable, writable::Interest as _},
            output::{gate::Gate, quantum::Quantum},
            router,
        },
        receive::Storage,
    },
    stream::{self, release},
    wire::packet::cid::Id,
};
mod app;
pub(in crate::runtime::endpoint) mod buffers;
pub(in crate::runtime::endpoint) mod idle;
pub(in crate::runtime::endpoint) mod run;

impl<'d, const ID: u8, H, B, A, M, Q, U: udp::Protocol>
    Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q, U>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
{
    pub fn new(socket: owner::Socket<'d, ID, H, B, M, Q, U>, handler: H, app: A) -> Self {
        let owner::Socket {
            datagram,
            rotation,
            udp,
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
                udp,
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

pub struct Native<'d, const ID: u8, H, B = Vec<u8>, Q = Sealed<'d>, U: udp::Protocol = udp::Off>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    pub(super) udp: U,
    rotation: cid::Schedule,
    pub(super) pooled: buffers::Pending<Q, Interest<'d, H, ID, B>>,
    flush: Gate,
    pub(crate) packet: Size,
}

impl<'d, const ID: u8, H, B, Q, U: udp::Protocol> Transport<'d, ID> for Native<'d, ID, H, B, Q, U>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    type Buffer = B;
    type Input = socket::raw::State<'d, route::KeyTag<ID>, Payload<Q, U::Buffer, U::Receipt>>;
    type Scope = marker::PhantomData<route::KeyTag<ID>>;
}

impl<'d, H, const ID: u8, B, A, M, Q, U: udp::Protocol>
    Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q, U>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    pub(in crate::runtime::endpoint) fn output(
        mut self: pin::Pin<&mut Self>,
        work: Work<'_, 'd>,
        quantum: &mut Quantum,
    ) -> quota::Admission<bool>
    where
        Self: Schedule<'d>,
    {
        let mut host = self.as_mut().project();
        let mut socket = host.input.as_mut();
        let mut mux = host.mux.as_mut();
        if !host.transport.has_output(&mux.state.outgoing.pending) {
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
                if slot.accepted() == writable::Receipt::Ready
                    && let Some(state) = H::writable(this.handler.as_mut())
                {
                    H::Writable::exchange(state, writable::Receipt::Ready);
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
                owner = match flight.send(socket.as_mut()) {
                    Ok(owner) => owner,
                    Err((flight, error)) => {
                        vacant.push_front(flight);
                        host.transport.flush.block();
                        break 'send error;
                    }
                };
                pending.consume(count, bytes);
            }
            if let Some(observer) = H::observer(this.handler.as_mut(), handler::Interest::Queued) {
                observer.observe(SocketEvent::Accepted(endpoint, owner, addr, bytes, shape));
            }
            drop(permit);
            return quota::Admission::Item(
                <Self as Schedule<'d>>::commit(self, grant).is_exhausted(),
            );
        };
        match error {
            RejectCause::QueueFull => return quota::Admission::Item(false),
            RejectCause::Resident { required, .. } if required.get() <= outgoing.bytes_capacity => {
                return quota::Admission::Item(false);
            }
            _ => {}
        }
        if let Some(observer) = H::observer(this.handler.as_mut(), handler::Interest::Socket) {
            observer.observe(SocketEvent::Rejected(endpoint, error));
        }
        let this = self.project();
        this.transport.stop(this.mux);
        quota::Admission::Item(true)
    }

    fn retire(self: pin::Pin<&mut Self>, work: maint::Work<'_, 'd>, now: clock::Moment<'d>) {
        let mut this = self.project();
        while let Some((owner, outcome, done)) = this.input.as_mut().sender_mut().retire(work) {
            this.transport.settle(
                this.mux.as_mut(),
                send::Owner::Queued(owner),
                outcome,
                done,
                now,
            );
        }
    }

    unsafe fn drive_socket(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        Self: Schedule<'d, Context = Quantum>,
    {
        let now = driver.driver_ref().clock().now();
        if !self.as_ref().project_ref().input.sender().is_accepting() {
            self.as_mut().retire(turn.maint(), now);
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
                            let mux = this.mux.project();
                            if let Some(observer) =
                                H::observer(mux.handler, handler::Interest::Flight)
                            {
                                observer.observe(SocketEvent::Transferred(
                                    mux.state.domain(),
                                    sent.queued(),
                                    sent.flight(),
                                ));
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

    fn drive_native(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: Work<'_, 'd>,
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

impl<'d, const ID: u8, H, B, Q, U: udp::Protocol> Native<'d, ID, H, B, Q, U>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    Q: buffer::Residency + buffer::raw::Source,
{
    pub(in crate::runtime::endpoint) fn connect<'auth, M>(
        &self,
        mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        auth: impl auth::Admission<M::Session, Authority = &'auth clients::Authority>,
        config: &mut options::Options,
        dcid: Id,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect>
    where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        config.cap_udp(self.packet);
        mux.open(now, peer, auth, config, dcid)
    }

    fn has_output(&self, pending: &endpoint::raw::Pending) -> bool {
        (self.pooled.is_some() || !pending.is_empty()) && self.flush.is_open()
    }

    fn stop<M>(&mut self, mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>)
    where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, ID>>,
    {
        self.rotation.seal();
        self.pooled.clear();
        if let Some(state) = H::writable(mux.as_mut().handler_mut()) {
            H::Writable::exchange(state, writable::Receipt::Idle);
        }
        mux.shutdown();
    }

    fn packet<'turn, M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        received: Result<(net::SocketAddr, packet::Packet<'turn, 'd>), ReceiveError>,
        socket: pin::Pin<
            &mut socket::raw::State<'d, route::KeyTag<ID>, Payload<Q, U::Buffer, U::Receipt>>,
        >,
        now: clock::Moment<'d>,
    ) where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
    {
        let (addr, packet) = match received {
            Ok(packet) => packet,
            Err(error) => {
                let this = mux.as_mut().project();
                if let Some(observer) = H::observer(this.handler, handler::Interest::Socket) {
                    observer.observe(SocketEvent::Receive(this.state.domain(), error));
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
        if self.udp.receive(addr, packet.as_ref()).is_break() {
            return;
        }
        let keep = socket.as_ref().retainer();
        mux.receive(now, addr, packet, keep);
    }

    fn settle<M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        owner: send::Owner<'d, route::KeyTag<ID>>,
        outcome: send::Outcome,
        done: slot::Occupied<'_, send::Payload<Payload<Q, U::Buffer, U::Receipt>>>,
        now: clock::Moment<'d>,
    ) where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
    {
        let failed = matches!(&outcome, send::Outcome::Submit(error)
            if error.cause() == SubmitCause::IdentityExhausted);
        let gso_fail = matches!(&outcome, send::Outcome::GsoFailed(_));
        let this = mux.as_mut().project();
        if let Some(observer) = H::observer(this.handler, handler::Interest::Socket) {
            observer.observe(SocketEvent::Settled(
                this.state.domain(),
                owner,
                done.destination,
                &outcome,
                done.as_ref(),
                now,
            ));
        }
        'reclaim: {
            let value: &Payload<Q, U::Buffer, U::Receipt> = Borrow::borrow(&done.value);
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
                Payload::Udp(packet) => {
                    // SAFETY: native retirement released this owner. Disarm the slot before
                    // delivering its receipt or dropping its buffer.
                    let packet = unsafe { ptr::read(packet) };
                    let _ = done.into_uninit();
                    packet.receipt.observe(outcome);
                    break 'reclaim;
                }
                Payload::Pooled(_) => {
                    drop(done);
                    break 'reclaim;
                }
            };
            let state = mux.as_mut().project().state;
            if gso_fail {
                for (position, epoch, path) in endpoint::raw::Gso::participants(&mut packet) {
                    let Some(row) = state
                        .table
                        .registry
                        .entries
                        .get_mut((position.get() - 1) as usize)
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
