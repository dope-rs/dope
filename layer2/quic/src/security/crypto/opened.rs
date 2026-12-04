use o3::buffer;
use std::ops;

use crate::wire::packet::{cid, header};

pub struct Opened<P> {
    pub(super) packet: P,
    pub(super) packet_number: header::Number,
    pub(super) body: ops::Range<usize>,
    pub(super) reserved_bits: u8,
    pub(super) cid: cid::Len,
}

impl<P> Opened<P> {
    pub const fn number(&self) -> header::Number {
        self.packet_number
    }

    pub(crate) const fn cid_len(&self) -> cid::Len {
        self.cid
    }

    pub fn into_parts(self) -> (header::Number, P, ops::Range<usize>) {
        (self.packet_number, self.packet, self.body)
    }

    pub(crate) const fn is_valid(&self) -> bool {
        self.reserved_bits == 0
    }
}

impl<P: buffer::raw::Source> Opened<P> {
    pub fn body(&self) -> &[u8] {
        // SAFETY: open admitted this initialized range in the same retained source.
        unsafe { self.packet.as_ref().get_unchecked(self.body.clone()) }
    }
}
