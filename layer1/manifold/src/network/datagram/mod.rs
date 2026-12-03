use std::{net, num};

use dope_core::{
    driver::{result, route::indices},
    io::datagram,
};
use o3::{base::num::bounded::Overflow, buffer::bytes::bounded, mem};

pub mod group;
pub mod packet;
pub mod plan;
mod prepared;
pub mod send;
mod socket;

pub use prepared::Prepared;
pub use socket::{Drain, Receive, Socket, Step};
pub const GSO_LIMITS: Option<datagram::GsoLimits> = datagram::GSO_LIMITS;

pub enum Source<'g> {
    Bind(net::SocketAddr),
    Adopt(datagram::Lease<'g>),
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

    pub const fn value(&self) -> &T {
        self.0.value()
    }

    pub fn into_parts(self) -> (T, RejectCause) {
        self.0.into_parts()
    }
}

const RECV_ARM_TAG: indices::SlotIndex = indices::SlotIndex::ZERO;
