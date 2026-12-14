use crate::io::{file, socket::accept};

/// The exact native request families and host flight identity being admitted.
pub trait Context {
    type Native: accept::Batch + file::File;
    type Target: Copy + Into<[u8; 3]> + for<'a, 'd> From<&'a Self::Datagram<'d>>;
    type Outbound: Copy + Into<[u8; 3]>;
    type Datagram<'d>;
    type Key: Copy;
}
