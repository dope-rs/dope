use std::mem;

use crate::conn::life::status::View;
use crate::stream;

/// Live slot backing retained by the three delivery journals.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Backing {
    /// Sent-packet and carrier slots.
    pub packet_bytes: usize,
    /// Retransmittable control slots.
    pub control_bytes: usize,
    /// Retransmittable stream slots.
    pub stream_bytes: usize,
}

impl Backing {
    pub fn new<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        view: View<'_, 'd, DOMAIN, B, TRACKED>,
    ) -> Self {
        let conn = view.conn;
        Self {
            packet_bytes: conn.protocol.egress.recovery.packet_journals.resident(),
            control_bytes: conn.protocol.control.storage.bytes(),
            stream_bytes: conn.streams.transmit.deliveries.resident(),
        }
    }

    #[must_use]
    pub const fn total(self) -> usize {
        self.packet_bytes
            .saturating_add(self.control_bytes)
            .saturating_add(self.stream_bytes)
    }
}

const _: () = {
    assert!(mem::size_of::<Backing>() == mem::size_of::<[usize; 3]>());
    assert!(mem::align_of::<Backing>() == mem::align_of::<usize>());
    assert!(!mem::needs_drop::<Backing>());
};
