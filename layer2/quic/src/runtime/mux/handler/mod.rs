use o3::base::cell::region::{self, Identity};

use std::{convert::Infallible, net::SocketAddr, num::NonZero, pin::Pin, time};

use dope::{
    core::io::datagram::{ReceiveError, Residency},
    manifold::network::datagram::{RejectCause, send},
};

use crate::conn::{id, scope, stream::BoundEvent};
use crate::runtime::mux;
use crate::{errors, stream};

pub mod writable;

#[repr(C)]
pub struct Close<'scope> {
    at: time::Instant,
    _brand: Identity<'scope>,
}

impl<'scope> Close<'scope> {
    pub(crate) fn new(at: time::Instant, seed: region::Seed<'scope>) -> Self {
        Self {
            at,
            _brand: seed.token().proof(),
        }
    }

    pub(crate) fn at(&self) -> time::Instant {
        self.at
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Shape {
    Plain,
    Segmented {
        segment_size: NonZero<u16>,
        datagrams: NonZero<usize>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Delivery {
    Push,
    Pull,
}

pub enum Change<T> {
    Established(T),
    EarlyRejected,
    Closing,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Interest {
    Transmit,
    Socket,
    Queued,
    Flight,
    Endpoint,
}

pub enum SocketEvent<'a, I: id::Temporal, const DOMAIN: u8> {
    Transmit(errors::Transmit<I, DOMAIN>),
    Receive(id::Domain<I, DOMAIN>, ReceiveError),
    Rejected(id::Domain<I, DOMAIN>, RejectCause),
    Accepted(
        id::Domain<I, DOMAIN>,
        I::Queued<DOMAIN>,
        SocketAddr,
        usize,
        Shape,
    ),
    Transferred(id::Domain<I, DOMAIN>, I::Queued<DOMAIN>, I::Flight<DOMAIN>),
    Settled(
        id::Domain<I, DOMAIN>,
        I::Owner<DOMAIN>,
        SocketAddr,
        &'a send::Outcome,
        &'a [u8],
        I::Observation,
    ),
    Opened(id::Domain<I, DOMAIN>),
    Finalized(id::Domain<I, DOMAIN>, Option<Residency>),
}

pub trait Observe<T> {
    fn observe(self, event: T);
}

impl<T> Observe<T> for Infallible {
    fn observe(self, _: T) {
        match self {}
    }
}

#[derive(Debug)]
pub struct Rejected;

pub trait Handler<'d, const DOMAIN: u8, B: stream::Recv, I: id::Temporal = id::Driver<'d>>:
    Sized
{
    type Connection;
    type Writable: writable::Interest;

    const ESTABLISHED: bool = false;
    const DATAGRAMS: Delivery = Delivery::Push;
    const STREAMS: Delivery = Delivery::Push;
    const EARLY_REJECTED: bool = false;
    const CLOSING: bool = false;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        conn: scope::Access<'scope, 'd, DOMAIN, B>,
        handle: id::Handle<I, DOMAIN>,
    ) -> Result<Self::Connection, Rejected>;

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, B>,
        _: id::Handle<I, DOMAIN>,
        _: Change<I::Observation>,
    ) -> mux::Disposition {
        mux::Disposition::Accept
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, B>,
        _: id::Handle<I, DOMAIN>,
        data: B,
        _: I::Observation,
    ) {
        drop(data);
    }

    fn stream<'scope, const READY: bool>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, DOMAIN, B>,
        _: id::Handle<I, DOMAIN>,
        _: BoundEvent<'scope>,
        _: I::Observation,
    ) -> mux::Disposition {
        mux::Disposition::Accept
    }

    fn close(
        self: Pin<&mut Self>,
        _: Close<'_>,
        state: Self::Connection,
        _: id::Handle<I, DOMAIN>,
    ) {
        drop(state);
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        drop(error);
    }

    fn observer(
        self: Pin<&mut Self>,
        _: Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, I, DOMAIN>>> {
        None::<Infallible>
    }

    fn writable(
        self: Pin<&mut Self>,
    ) -> Option<&mut <Self::Writable as writable::Interest>::State> {
        None
    }

    fn has_writable(&self) -> bool {
        false
    }
}
