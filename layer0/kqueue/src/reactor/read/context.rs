use crate::table::{self, change};

/// Typed read identity and address-space projections retained by one driver.
pub trait Context: Copy {
    type Slots: table::Slots<Physical: Into<u32>>;
    type Key: Copy + Eq + Into<usize> + Into<<Self::Slots as change::Slots>::Data>;
    type Datagram: Copy;
    type Peer: Copy;
    type Flow: Copy + Eq;
    type Operation: Copy;

    const ACCEPT: Self::Operation;
    const RECV: Self::Operation;
    const MESSAGE: Self::Operation;
}
