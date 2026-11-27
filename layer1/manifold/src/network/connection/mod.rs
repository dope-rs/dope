use std::mem;

use dope_core::io::transfer;

pub(crate) mod duplex;
pub mod egress;
pub mod event;
pub mod identity;
pub mod oneshot;
pub mod pool;
pub(crate) mod setup;
pub mod slot;

/// Bytes proven to fit in the exact plain view handed to the wire.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Consumed(transfer::Len);

impl Consumed {
    pub const fn into_len(self) -> transfer::Len {
        self.0
    }

    pub(crate) const fn proven(amount: transfer::Len) -> Self {
        Self(amount)
    }
}

const _: () = assert!(mem::size_of::<Consumed>() == mem::size_of::<transfer::Len>());
