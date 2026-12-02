use o3::base::cell::region::Identity;

use std::{net::SocketAddr, pin::Pin, time};

use dope::core::{
    driver::schedule::clock,
    io::datagram::{ReceiveError, Residency},
};
use dope::manifold::network::datagram::{RejectCause, send};

use crate::conn::{id, scope, stream::BoundEvent};
use crate::runtime::mux;
use crate::{errors, stream};

pub mod writable;

#[repr(C)]
pub struct Close<'scope> {
    at: time::Instant,
    brand: Identity<'scope>,
}

impl<'scope> Close<'scope> {
    pub(crate) fn new(brand: Identity<'scope>, at: time::Instant) -> Self {
        Self { at, brand }
    }

    pub(crate) fn at(&self) -> time::Instant {
        self.at
    }

    pub(crate) const fn brand(&self) -> Identity<'scope> {
        self.brand
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Shape {
    Plain,
    Segmented {
        segment_size: std::num::NonZero<u16>,
        datagrams: std::num::NonZero<usize>,
    },
}

pub trait Handler<'d, const DOMAIN: u8, B: stream::Recv, I: id::Temporal = id::Driver<'d>>:
    Sized
{
    type Connection;
    type Writable: writable::Interest;

    const ESTABLISHED: bool = false;
    const DEFER_ESTABLISHED: bool = false;
    const DATAGRAMS: bool = false;
    const PULL_DATAGRAMS: bool = false;
    const STREAMS: bool = false;
    const PULL_STREAMS: bool = false;
    const EARLY_REJECTED: bool = false;
    const CLOSING: bool = false;
    const SOCKET: bool = false;
    const INGRESS: bool = false;
    const ENDPOINT: bool = false;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        connection: scope::Access<'scope, 'd, DOMAIN, B>,
        handle: id::Handle<I, DOMAIN>,
    ) -> Option<Self::Connection>;

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, B>,
        _: id::Handle<I, DOMAIN>,
        _: I::Observation,
    ) {
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, B>,
        _: id::Handle<I, DOMAIN>,
        _: B,
        _: I::Observation,
    ) {
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, B>,
        _: id::Handle<I, DOMAIN>,
        _: BoundEvent<'scope>,
        _: I::Observation,
    ) -> mux::Disposition {
        mux::Disposition::Accept
    }

    fn early_stream<'scope>(
        self: Pin<&'scope mut Self>,
        application: &'scope mut Self::Connection,
        connection: scope::Access<'scope, 'd, DOMAIN, B>,
        handle: id::Handle<I, DOMAIN>,
        event: BoundEvent<'scope>,
        at: I::Observation,
    ) -> mux::Disposition {
        self.stream(application, connection, handle, event, at)
    }

    fn early_rejected(self: Pin<&mut Self>, _: &mut Self::Connection, _: id::Handle<I, DOMAIN>) {}

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, B>,
        _: id::Handle<I, DOMAIN>,
    ) {
    }

    fn close(self: Pin<&mut Self>, _: Close<'_>, _: Self::Connection, _: id::Handle<I, DOMAIN>) {}

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, _: errors::Receive, _: usize) {}

    fn ingress<'driver>(self: Pin<&mut Self>, _: SocketAddr, _: usize, _: clock::Moment<'driver>) {}

    fn transmit(self: Pin<&mut Self>, _: errors::Transmit<I, DOMAIN>) {}

    fn receive_error(self: Pin<&mut Self>, _: id::Domain<I, DOMAIN>, _: ReceiveError) {}

    fn rejected(self: Pin<&mut Self>, _: id::Domain<I, DOMAIN>, _: RejectCause) {}

    fn accepted(
        self: Pin<&mut Self>,
        _: id::Domain<I, DOMAIN>,
        _: I::Queued<DOMAIN>,
        _: SocketAddr,
        _: usize,
        _: Shape,
    ) {
    }

    fn transferred(
        self: Pin<&mut Self>,
        _: id::Domain<I, DOMAIN>,
        _: I::Queued<DOMAIN>,
        _: I::Flight<DOMAIN>,
    ) {
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _: id::Domain<I, DOMAIN>,
        _: I::Queued<DOMAIN>,
        _: SocketAddr,
        _: &send::Outcome,
        _: &[u8],
        _: I::Observation,
    ) {
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _: id::Domain<I, DOMAIN>,
        _: I::Flight<DOMAIN>,
        _: SocketAddr,
        _: &send::Outcome,
        _: &[u8],
        _: I::Observation,
    ) {
    }

    fn opened(self: Pin<&mut Self>, _: id::Domain<I, DOMAIN>) {}

    fn finalized(self: Pin<&mut Self>, _: id::Domain<I, DOMAIN>, _: Option<Residency>) {}

    fn writable(self: Pin<&mut Self>) {}

    fn has_writable(&self) -> bool {
        false
    }

    fn clear(self: Pin<&mut Self>) {}
}
