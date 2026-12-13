use dope::core::{
    driver::{
        self,
        result::SubmitCause,
        route,
        schedule::{app::Work, clock, maint},
    },
    io::datagram::{ReceiveError, Residency},
};
use dope::manifold::network::datagram::{RejectCause, send};
use o3::{
    base::Either,
    buffer::{self, pool::borrowed::Frozen},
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
    proto::{cid, datagram::Size},
    runtime::{
        endpoint::{self, Host, Interest, Schedule, Transport, owner, sealed::Pending, udp},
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
mod sealed;
pub(in crate::runtime::endpoint) use sealed::Sealed;
pub(in crate::runtime::endpoint) mod idle;
pub(in crate::runtime::endpoint) mod run;
pub(in crate::runtime::endpoint) mod spec;

pub struct Native<'d, const ID: u8, H, B = Vec<u8>, Q = Frozen<'d>, U: udp::Protocol = udp::Off>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    endpoint::Wire<Q, U>: 'd,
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

    pub(super) fn has_output(&self, pending: &Pending) -> bool {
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
        received: Result<(net::SocketAddr, crate::Inbound<'turn, 'd, ID>), ReceiveError>,
        socket: pin::Pin<&mut endpoint::SocketState<'d, ID, Q, U>>,
        clock: clock::Clock<'_, 'd>,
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
                    if error.cause() != SubmitCause::Full)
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
        let len = packet.len();
        if let Err(error) = B::receive(mux.as_mut(), addr, packet, &socket, clock.now().into_raw())
        {
            H::packet_error(mux.handler_mut(), addr, error, len);
        }
    }

    pub(super) fn settle<const FINAL: bool, M>(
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
            if error.cause() != SubmitCause::Full);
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
            let packet = match send::Payload::take(done).into_inner() {
                Either::Left(packet) => packet,
                Either::Right(Either::Right(packet)) => {
                    let (_bytes, receipt) = packet.into_parts();
                    receipt.observe(outcome);
                    break 'reclaim;
                }
                Either::Right(Either::Left(_)) => break 'reclaim,
            };
            let state = mux.as_mut().project().state;
            if gso_fail && let Either::Right(Either::Left(batch)) = &packet {
                let entries = &mut state.table.registry.entries;
                for (position, epoch, path) in batch.records() {
                    if let Some((current, slot)) = entries.get_mut(position.into())
                        && current == epoch
                    {
                        slot.reject_gso(path);
                    }
                }
            }
            if !FINAL {
                state.outgoing.cache.recycle(Flight::storage(packet));
            }
        }
        if failed && !mux.state.lifecycle.shutting_down {
            self.stop(mux);
        }
    }
}

impl<'d, const ID: u8, H, B, A, M, Q, U: udp::Protocol>
    endpoint::Endpoint<'d, ID, endpoint::Bundle<H, A, M, Native<'d, ID, H, B, Q, U>>>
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
        } = socket;
        Self {
            input: datagram,
            mux: router::Router {
                state,
                server,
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

impl<'d, H, const ID: u8, B, Q, U: udp::Protocol> Native<'d, ID, H, B, Q, U>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    fn network<A, M: owner::Binding<'d, ID>>(
        mut endpoint: pin::Pin<&mut Host<'d, ID, H, B, A, M, Q, U>>,
        source: idle::Net,
        now: clock::Moment<'d>,
        work: Work<'_, 'd>,
        quantum: &mut Quantum,
    ) -> quota::Admission<bool>
    where
        Host<'d, ID, H, B, A, M, Q, U>: Schedule<'d, ID>,
    {
        if source == idle::Net::Transport {
            return endpoint.project().mux.transport(now, work);
        }
        let mut host = endpoint.as_mut().project();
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
                    addr = pending.get().0;
                    bytes = pending.get().1.as_ref().len();
                    shape = handler::Shape::Plain;
                    owner = match socket.as_mut().sender_mut().queue_slot(pending) {
                        Ok(owner) => owner,
                        Err(rejected) => {
                            H::Writable::exchange(interest, writable::Receipt::Ready);
                            break 'send rejected;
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
                    let (flight, target) = front.get();
                    let count = flight.packet_count().into();
                    let Some(reserved) = credit.try_reserve(count) else {
                        return quota::Admission::Item(true);
                    };
                    grant = reserved;
                    addr = target.addr;
                    bytes = flight.as_ref().len();
                    shape = match flight.segment_size() {
                        None => handler::Shape::Plain,
                        Some(size) => handler::Shape::Segmented {
                            segment_size: size,
                            datagrams: count,
                        },
                    };
                    owner = match socket.as_mut().sender_mut().queue_front(front, addr) {
                        Ok(owner) => owner,
                        Err(rejected) => break 'send rejected,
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
            return quota::Admission::Item(endpoint.commit(grant).is_exhausted());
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
        host.transport.stop(host.mux);
        quota::Admission::Item(true)
    }

    pub(super) fn retire<M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        mut input: pin::Pin<&mut endpoint::SocketState<'d, ID, Q, U>>,
        work: maint::Work<'_, 'd>,
        now: clock::Moment<'d>,
    ) where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        while let Some((owner, outcome, done)) = input.as_mut().sender_mut().retire(work) {
            self.settle::<false, _>(mux.as_mut(), send::Owner::Queued(owner), outcome, done, now);
        }
    }

    pub(super) fn drive<A, M: owner::Binding<'d, ID>>(
        mut endpoint: pin::Pin<&mut Host<'d, ID, H, B, A, M, Q, U>>,
        now: clock::Moment<'d>,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        Host<'d, ID, H, B, A, M, Q, U>: Schedule<'d, ID, Context = Quantum>,
    {
        let this = endpoint.as_mut().project();
        if this.mux.state.lifecycle.shutting_down {
            endpoint.drain(now, work);
            return;
        }
        this.transport.flush.open();
        endpoint.drive_work(now, work, driver, &mut Quantum::new());
    }
}
