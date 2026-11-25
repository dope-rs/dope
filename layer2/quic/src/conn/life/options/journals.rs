use crate::conn;
use conn::machine::storage;
use storage::capacity;

pub(super) struct Journals {
    pub(super) packet: capacity::Capacity<capacity::Packet>,
    pub(super) crypto: capacity::Capacity<capacity::Crypto>,
    pub(super) control: capacity::Capacity<capacity::Control>,
    pub(super) stream: capacity::Capacity<capacity::Stream>,
}

impl Journals {
    pub(super) fn promote(self) -> capacity::Capacities {
        capacity::Capacities::new(self.packet, self.crypto, self.control, self.stream)
    }

    pub(super) fn from(limits: capacity::Capacities) -> Self {
        Self {
            packet: limits.packet(),
            crypto: limits.crypto(),
            control: limits.control(),
            stream: limits.stream(),
        }
    }
}

impl Default for Journals {
    fn default() -> Self {
        Self::from(capacity::Capacities::default())
    }
}
