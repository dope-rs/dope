use dope::core::{
    driver::{
        self,
        result::SubmitCause,
        route,
        schedule::{app::Work, clock, maint},
    },
    io::datagram::{ReceiveError, Residency},
};
use dope::manifold::network::datagram::{RejectCause, packet, send};
use o3::{
    base::Either,
    buffer,
    depot::queue::ring,
    mem::{quota, slot},
};
use std::{marker, net, pin};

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
            output::{Flight, gate::Gate, quantum::Quantum},
            router,
        },
        receive::Storage,
    },
    stream::{self, release},
    wire::packet::cid::Id,
};
pub(in crate::runtime::endpoint) mod buffers;
pub(in crate::runtime::endpoint) mod idle;
pub(in crate::runtime::endpoint) mod run;

pub(super) struct Front<'a>(pub(super) ring::raw::Front<'a, Flight>);

impl buffer::Residency for Front<'_> {
    fn resident(&self) -> usize {
        self.0.get().resident()
    }
}

pub struct Native<'d, const ID: u8, H, B = Vec<u8>, Q = Sealed<'d>, U: udp::Protocol = udp::Off>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    pub(super) udp: U,
    pub(super) rotation: cid::Schedule,
    pub(super) pooled: buffers::Pending<Q, Interest<'d, H, ID, B>>,
    pub(super) flush: Gate,
    pub(crate) packet: Size,
}

impl<'d, const ID: u8, H, B, Q, U: udp::Protocol> Transport<'d, ID> for Native<'d, ID, H, B, Q, U>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    type Buffer = B;
    type Input = endpoint::SocketState<'d, ID, Q, U>;
    type Scope = marker::PhantomData<route::KeyTag<ID>>;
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

    pub(super) fn has_output(&self, pending: &endpoint::raw::Pending) -> bool {
        (self.pooled.is_some() || !pending.is_empty()) && self.flush.is_open()
    }

    pub(super) fn stop<M>(&mut self, mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>)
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

    pub(super) fn packet<'turn, M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        received: Result<(net::SocketAddr, packet::Packet<'turn, 'd>), ReceiveError>,
        socket: pin::Pin<&mut endpoint::SocketState<'d, ID, Q, U>>,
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
        let len = packet.len();
        if let Err(error) = B::receive(mux.as_mut(), addr, packet, keep, now.into_raw())
            && let Some(observer) = H::observer(mux.handler_mut(), handler::Interest::Transport)
        {
            observer.observe(SocketEvent::Packet(addr, error, len));
        }
    }

    pub(super) fn settle<M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        owner: send::Owner<'d, route::KeyTag<ID>>,
        outcome: send::Outcome,
        done: slot::Occupied<'_, send::Payload<endpoint::Wire<Q, U>>>,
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
            let mut packet = match send::Payload::take(done).into_inner() {
                Payload::Owned(bytes) => bytes,
                Payload::Retry(suffix) => suffix.into_storage(),
                Payload::Udp(packet) => {
                    packet.receipt.observe(outcome);
                    break 'reclaim;
                }
                Payload::Pooled(_) => break 'reclaim,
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
        if !host.transport.flush.is_open() {
            return quota::Admission::Empty;
        }
        let mut this = host.mux.as_mut().project();
        let outgoing = &mut this.state.outgoing;
        let source = if let Some(entry) = host.transport.pooled.front() {
            Either::Left(entry)
        } else if let Some(front) = outgoing.pending.flights.front_entry() {
            Either::Right(front)
        } else {
            return quota::Admission::Empty;
        };
        let Some(permit) = work.permit() else {
            return quota::Admission::Exhausted;
        };
        let error = 'send: {
            let Some(credit) = quantum.credit() else {
                return quota::Admission::Item(true);
            };
            let owner;
            let addr;
            let bytes;
            let shape;
            let grant;
            match source {
                Either::Left((pending, interest)) => {
                    grant = credit.one();
                    addr = pending.0.get().0;
                    bytes = pending.as_ref().len();
                    shape = handler::Shape::Plain;
                    owner = match socket.as_mut().queue_to(pending, addr) {
                        Ok(owner) => owner,
                        Err(rejected) => {
                            H::Writable::exchange(interest, writable::Receipt::Ready);
                            break 'send rejected.cause();
                        }
                    };
                    if H::Writable::exchange(interest, writable::Receipt::Idle)
                        == writable::Receipt::Ready
                        && let Some(state) = H::writable(this.handler.as_mut())
                    {
                        H::Writable::exchange(state, writable::Receipt::Ready);
                    }
                }
                Either::Right(front) => {
                    let flight = front.get();
                    let count = flight.packet_count();
                    let Some(reserved) = credit.try_reserve(count) else {
                        return quota::Admission::Item(true);
                    };
                    grant = reserved;
                    addr = flight.addr();
                    bytes = flight.byte_len();
                    shape = match flight.segment_size() {
                        None => handler::Shape::Plain,
                        Some(size) => handler::Shape::Segmented {
                            segment_size: size,
                            datagrams: count,
                        },
                    };
                    owner = match socket
                        .as_mut()
                        .sender_mut()
                        .payload::<_, endpoint::Wire<Q, U>>(Front(front), addr)
                    {
                        Ok(owner) => owner,
                        Err(rejected) => break 'send rejected.cause(),
                    };
                    outgoing.pending.consume(count, bytes);
                }
            }
            if let Some(observer) = H::observer(this.handler.as_mut(), handler::Interest::Queued) {
                observer.observe(SocketEvent::Accepted(
                    this.state.domain(),
                    owner,
                    addr,
                    bytes,
                    shape,
                ));
            }
            drop(permit);
            return quota::Admission::Item(
                <Self as Schedule<'d>>::commit(self, grant).is_exhausted(),
            );
        };
        host.transport.flush.block();
        match error {
            RejectCause::QueueFull => return quota::Admission::Item(false),
            RejectCause::Resident { required, .. } if required.get() <= outgoing.bytes_capacity => {
                return quota::Admission::Item(false);
            }
            _ => {}
        }
        if let Some(observer) = H::observer(this.handler.as_mut(), handler::Interest::Socket) {
            observer.observe(SocketEvent::Rejected(this.state.domain(), error));
        }
        let this = self.project();
        this.transport.stop(this.mux);
        quota::Admission::Item(true)
    }

    pub(super) fn retire(
        self: pin::Pin<&mut Self>,
        work: maint::Work<'_, 'd>,
        now: clock::Moment<'d>,
    ) {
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

    pub(super) fn drive_native(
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
