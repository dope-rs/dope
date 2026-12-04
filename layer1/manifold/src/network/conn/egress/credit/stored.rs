use dope_core::io::transfer;
use dope_net::link::egress::{Resident, lane::Lane};

pub(crate) struct Stored {
    pub(crate) total: transfer::NonZero,
    pub(crate) bytes: transfer::NonZero,
    pub(crate) resident: Resident,
    pub(crate) lane: Lane,
}

pub(crate) enum Prefix {
    Whole { remaining: transfer::Len },
    Partial,
}

impl Stored {
    pub(crate) fn consume(&mut self, bytes: transfer::Len) -> Prefix {
        let total = transfer::Len::from_nonzero(self.bytes);
        match total.checked_sub(bytes) {
            Some(rest) => {
                self.bytes = rest;
                Prefix::Partial
            }
            None => Prefix::Whole {
                remaining: bytes.abs_diff(total),
            },
        }
    }
}
