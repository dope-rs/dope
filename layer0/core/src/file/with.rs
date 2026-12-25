use crate::{file, socket};
use dope_sys::ring;

/// what goes with a request beside its files, names and bytes
pub enum With {
    /// how to open
    How(file::How),
    /// what the kernel finds
    Facts(ring::raw::Stat),
    /// who is dialled
    Peer(socket::Peer),
}
