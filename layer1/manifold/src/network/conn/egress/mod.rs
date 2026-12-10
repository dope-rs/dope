use dope_core::io::transfer;
use dope_net::link::egress::{Charge, WireError, load};
use reserve::{error::Full, exact};

pub mod credit;
pub mod exec;
pub mod metadata;
pub mod pair;
pub mod reserve;
mod seal;
mod sealed;
pub(crate) mod storage;

pub(crate) use seal::Seal;
pub use sealed::nonempty::NonEmpty;

pub(crate) const IOV_CAP: usize = 32;

/// Exact drain state of one connection's admitted egress.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Pending {
    Absent,
    Present,
}

const _: () = {
    assert!(std::mem::size_of::<Pending>() == std::mem::size_of::<bool>());
    assert!(std::mem::align_of::<Pending>() == std::mem::align_of::<bool>());
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cleared {
    /// The lane is empty and may be reused.
    Done,
    /// Retained entries remain, but this turn admitted no more cleanup work.
    Retry,
    /// A kernel flight still retains the lane.
    Waiting,
}

/// Immutable wire lengths or no weight accounting.
pub trait Weight: Seal + Copy + Default {
    fn counter(&mut self) -> Option<&mut usize>;

    fn refund(&mut self, wire: transfer::NonZero) {
        if let Some(total) = self.counter() {
            *total = total.wrapping_sub(wire.into_nonzero().get() as usize);
        }
    }
}

impl Weight for usize {
    fn counter(&mut self) -> Option<&mut usize> {
        Some(self)
    }
}

impl Weight for () {
    fn counter(&mut self) -> Option<&mut usize> {
        None
    }
}

#[derive(Debug)]
pub enum Failure {
    Capacity(Reject),
    Mismatch(Cause),
    Reserve(exact::Failure),
    Bound { charge: Charge, maximum: usize },
}

#[derive(Debug)]
pub enum Cause {
    Payload(load::Error),
    Wire(WireError),
}

#[derive(Debug)]
pub enum Reject {
    Geometry(Full),
    Header,
}
