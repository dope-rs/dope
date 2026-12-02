#![deny(unsafe_code)]

use crate::runtime::endpoint::Payload;
use dope::core::driver::{result::SubmitCause, route};
use o3::mem::quota;

use dope::core::io::datagram::ReceiveError;
use o3::buffer;

use crate::proto::{
    cid,
    datagram::{Sealed, Size},
};

pub(in crate::runtime) mod buffers;

use std::{net::SocketAddr, ops::ControlFlow, pin};

use dope::{
    core::driver::{
        self,
        schedule::{self, app, clock},
    },
    manifold::network::datagram::{self, packet},
};
use handler::writable;
use output::{gate::Gate, quantum::Quantum};

use crate::{
    conn::id,
    runtime::{
        endpoint::{Endpoint, Idle, Interest, Schedule, Transport, owner},
        mux::{auth, handler, output, router},
        receive::Storage,
    },
    stream,
};

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime) enum Net {
    Output,
    Transport,
}

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime) enum Work {
    Application,
    Output,
    Transport,
}

pub struct Native<'d, const ID: u8, H, B = Vec<u8>, Q = Sealed<'d>>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    pub(in crate::runtime::endpoint) rotation: cid::Schedule,
    pub(in crate::runtime::endpoint) pooled: buffers::Pending<Q, Interest<'d, H, ID, B>>,
    pub(in crate::runtime::endpoint) flush: Gate,
    pub(crate) packet: Size,
}

impl<'d, const ID: u8, H, B, Q> Transport<'d, ID> for Native<'d, ID, H, B, Q>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    type Buffer = B;
    type Input = datagram::Socket<'d, route::KeyTag<ID>, Payload<Q>>;
    type Scope = std::marker::PhantomData<route::KeyTag<ID>>;
}

impl<'d, const ID: u8, H, B, Q> Native<'d, ID, H, B, Q>
where
    B: stream::Recv,
    Q: buffer::Residency + buffer::raw::Source,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
{
    pub(super) fn stop<M>(&mut self, mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>)
    where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, ID>>,
    {
        self.rotation.seal();
        self.pooled.clear();
        H::clear(mux.as_mut().handler_mut());
        mux.begin_shutdown();
    }

    pub(super) fn packet<'turn, M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        received: Result<(SocketAddr, packet::Packet<'turn, 'd>), ReceiveError>,
        socket: pin::Pin<&mut datagram::Socket<'d, route::KeyTag<ID>, Payload<Q>>>,
        now: clock::Moment<'d>,
    ) where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        B: Storage<'d>,
        for<'h, 'peer> pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
                id::Handle<id::Driver<'d>, ID>,
                &'peer SocketAddr,
            >,
    {
        let (addr, packet) = match received {
            Ok(packet) => packet,
            Err(error) => {
                let endpoint = mux.as_ref().get_ref().domain();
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
        crate::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>,
{
    pub(super) fn native_progress(
        self: pin::Pin<&Self>,
        clock: clock::Clock<'_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()>
    where
        Self: Schedule<'d>,
    {
        let this = self.project_ref();
        if this.mux.state.lifecycle.shutting_down {
            return if this.mux.is_done() {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            };
        }
        let writable = this.mux.handler().has_writable();
        let output = (this.transport.pooled.is_some() || this.mux.has_output())
            && this.transport.flush.is_open();
        let now = clock.now();
        let native = this.mux.as_ref().schedule(now.into_raw());
        let app = <Self as Schedule<'d>>::has_work(self);
        if writable || output || native.is_break() || app {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state {
            if let ControlFlow::Continue(Some(at)) = native {
                waits.until(now.deadline_at(at));
            }
            if let Some(until) = this.transport.rotation.deadline() {
                waits.until(clock.deadline_at(until));
            }
        }
        ControlFlow::Continue(())
    }

    pub(super) fn output(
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
        let output = (host.transport.pooled.is_some() || mux.as_ref().has_output())
            && host.transport.flush.is_open();
        if !output {
            return quota::Admission::Empty;
        }
        let Some(permit) = work.permit() else {
            return quota::Admission::Exhausted;
        };
        let endpoint = mux.as_ref().get_ref().domain();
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
                let remaining_packets = pending.packets - count.get();
                let remaining_bytes = pending.bytes - bytes;
                owner = match flight.send(socket.as_mut()) {
                    Ok(owner) => owner,
                    Err((flight, error)) => {
                        vacant.push_front(flight);
                        host.transport.flush.block();
                        break 'send error;
                    }
                };
                pending.packets = remaining_packets;
                pending.bytes = remaining_bytes;
            }
            if H::SOCKET {
                H::accepted(this.handler.as_mut(), endpoint, owner, addr, bytes, shape);
            }
            drop(permit);
            <Self as Schedule<'d>>::accepted(self.as_mut());
            return quota::Admission::Item(grant.commit().is_exhausted());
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

    pub(super) fn drive_native(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        Self: Schedule<'d, Context = Quantum>,
    {
        if !self.as_mut().begin(now, work) {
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
        crate::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>,
{
    type Cycle = Net;
    type Context = Quantum;
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&Self>) -> NetGraph {
        self.get_ref().app.work
    }
    fn account(self: pin::Pin<&mut Self>, source: Net) {
        self.project().app.work.account(source);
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
        now: std::time::Instant,
    ) -> Result<super::control::Sender<'a, 'd, 'pool, ID, H, B, M::Mode>, super::control::SendError>
    {
        let host = self.project();
        if host.mux.state.lifecycle.shutting_down {
            return Err(super::control::SendError::Closed);
        }
        let slot = host
            .transport
            .pooled
            .vacant()
            .ok_or(super::control::SendError::Full)?;
        Ok(super::control::Sender {
            slot,
            mux: host.mux,
            now,
        })
    }
}
