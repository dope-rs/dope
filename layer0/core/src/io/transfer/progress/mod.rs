pub mod raw;
mod sealed;

pub use sealed::state::State;

use crate::io::transfer;

/// Exact amount rejected by a bounded progress transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Exceeded {
    requested: transfer::Len,
    available: transfer::Len,
}

impl Exceeded {
    pub const fn requested(self) -> transfer::Len {
        self.requested
    }

    pub const fn available(self) -> transfer::Len {
        self.available
    }
}
