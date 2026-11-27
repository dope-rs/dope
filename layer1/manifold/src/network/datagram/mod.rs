use std::num;

use dope_core::{
    driver::{result, route::indices},
    io::datagram,
};
use o3::{buffer::bytes::bounded::Overflow, mem};

pub mod group;
pub mod packet;
pub mod plan;
mod prepared;
pub mod send;
mod socket;

pub use prepared::{Prepared, Source};
pub use socket::{Drain, Receive, Socket, Step};
pub const GSO_LIMITS: Option<datagram::GsoLimits> = datagram::GSO_LIMITS;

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
    Transfer(Overflow),
    BudgetMissing {
        required: usize,
    },
    Resident {
        required: num::NonZero<usize>,
        available: usize,
    },
    GsoUnavailable,
    GsoShape(datagram::Shape),
}

impl From<datagram::GsoError> for RejectCause {
    fn from(cause: datagram::GsoError) -> Self {
        match cause {
            datagram::GsoError::Unavailable => Self::GsoUnavailable,
            datagram::GsoError::Shape(cause) => Self::GsoShape(cause),
        }
    }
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
