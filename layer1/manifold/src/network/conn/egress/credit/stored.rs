use dope_core::io::transfer;

pub(in crate) struct Stored {
    pub(in crate) total: transfer::NonZero,
    pub(in crate) bytes: transfer::NonZero,
    pub(in crate) resident: dope_net::link::egress::Resident,
    pub(in crate) lane: dope_net::link::egress::lane::Lane,
}

pub(in crate) enum Prefix {
    Whole { remaining: transfer::Len },
    Partial,
}

impl Stored {
    pub(in crate) fn consume(&mut self, bytes: transfer::Len) -> Prefix {
        let total = transfer::Len::from_nonzero(self.bytes);
        match total.checked_sub(bytes) {
            Some(rest) => {
                self.bytes = rest;
                Prefix::Partial
            }
            None => Prefix::Whole { remaining: bytes.abs_diff(total) },
        }
    }
}
