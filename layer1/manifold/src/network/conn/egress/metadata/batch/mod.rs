use crate::network::conn::egress::{self, credit};
use dope_net::link::egress::{Entries, Rejection, Resident};

mod sealed;
pub use sealed::draft::Draft;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Plan(credit::Amount);

impl Plan {
    pub const fn new(entries: Entries, resident: Resident) -> Result<Self, Empty> {
        if entries.is_empty() {
            return Err(Empty);
        }
        Ok(Self(credit::Amount::new(entries, resident)))
    }

    pub(in crate::network::conn::egress) const fn amount(self) -> credit::Amount {
        self.0
    }
}

const _: () = assert!(std::mem::size_of::<Plan>() == std::mem::size_of::<u64>());

/// A metadata batch must reserve at least one entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Empty;

#[must_use]
#[derive(Debug)]
pub struct Rejected<T> {
    pub load: egress::NonEmpty<T>,
    pub reason: Rejection,
}
