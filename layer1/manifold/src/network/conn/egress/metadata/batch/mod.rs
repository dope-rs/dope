use crate::network::conn::egress;
use dope_net::link::egress::{Entries, Rejection, Resident};

mod sealed;
pub use sealed::draft::Draft;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Plan([u32; 2]);

impl Plan {
    pub const fn new(entries: Entries, resident: Resident) -> Result<Self, Empty> {
        if entries.is_empty() {
            return Err(Empty);
        }
        Ok(Self([entries.raw(), resident.raw()]))
    }

    pub(in crate::network::conn::egress) const fn amount(self) -> [u32; 2] {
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
