use std::{marker::PhantomData, net, num, ops::ControlFlow};

use dope_core::{
    driver::{
        result,
        route::{self, indices},
    },
    io::{datagram, event},
};
use o3::{
    base::{Either, num::bounded::Overflow},
    buffer::{bytes::bounded, pool, resident::Charge, storage::provided},
    depot::arena::slab::sibling,
    mem,
};

pub mod group;
pub mod packet;
pub mod plan;
mod prepared;
pub mod send;
pub mod socket;
use send::flights;

type Tag<ID, K> = <ID as route::Materialize<K>>::With;
type Route<ID> = ((<ID as route::Identity>::Path, ()), ());
type Key<'d, ID> = sibling::Key<'d, Route<ID>, { route::SLOT_MASK as u32 + 1 }>;
type Delivery<'event, 'd, ID, T> =
    ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Option<T>>;
type Billed<'d, P> = crate::Received<'d, provided::raw::Paid<P>>;
type Routed<'d, P> = Either<
    pool::Cursor,
    provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, provided::raw::Paid<P>, ()>>,
>;
type Native<'turn, 'd, P> = provided::raw::Turn<'turn, 'd, Billed<'d, P>, packet::Dispatch>;
type Received<'turn, 'd, P> =
    Result<(net::SocketAddr, Native<'turn, 'd, P>), datagram::ReceiveError>;
type Queued<'d, B, M> = (
    send::Payload<B>,
    (Option<Charge<'d>>, <M as send::Mode>::Queued),
);
type Flight<'d, B, M> = (
    send::Payload<B>,
    (<M as send::Mode>::Flight, flights::Message<'d>),
);

pub use prepared::Prepared;
pub const GSO_LIMITS: Option<datagram::GsoLimits> = datagram::GSO_LIMITS;

pub enum Source<'g> {
    Bind(net::SocketAddr),
    Adopt(datagram::Lease<'g>),
}

impl From<net::SocketAddr> for Source<'_> {
    fn from(address: net::SocketAddr) -> Self {
        Self::Bind(address)
    }
}

impl<'g> From<datagram::Lease<'g>> for Source<'g> {
    fn from(socket: datagram::Lease<'g>) -> Self {
        Self::Adopt(socket)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RejectCause {
    Inactive,
    QueueFull,
    IdentityExhausted,
    Submit(result::SubmitError),
    Slot {
        requested: indices::SlotIndex,
        capacity: usize,
    },
    Transfer(Overflow<{ bounded::MAX as u32 }>),
    BudgetMissing {
        required: usize,
    },
    Resident {
        required: num::NonZero<usize>,
        available: usize,
    },
}

#[must_use = "a rejected datagram owner must be recovered or handled"]
#[repr(transparent)]
pub struct Rejected<T>(mem::Rejected<T, RejectCause>);

impl<T> Rejected<T> {
    pub(crate) const fn new(value: T, cause: RejectCause) -> Self {
        Self(mem::Rejected::new(value, cause))
    }

    pub const fn cause(&self) -> RejectCause {
        *self.0.error()
    }

    pub fn into_parts(self) -> (T, RejectCause) {
        self.0.into_parts()
    }
}

const RECV_ARM_TAG: indices::SlotIndex = indices::SlotIndex::ZERO;
