use {
    dope_core::dope_sys::io::socket::addr,
    dope_manifold::client::close::Reason,
    o3::{alloc, mem::credit::fair},
};

mod flight;
pub mod policy;
mod profile;
pub use profile::Profile;
pub mod reject;
pub mod requests;
pub mod wait;

pub use flight::Flight;

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Exhausted),
    Lane(usize),
    Capacity(fair::Cause<usize>),
    Peer(addr::Error),
    Endpoint(usize),
    MissingPayload,
    FlushPayload(usize),
    SentPayload(usize),
    Cancel { bytes: usize, closed: usize },
    Bytes(Vec<u8>),
    Quarantine(Reason),
    Closed { actual: usize, maximum: usize },
    Unassigned(usize),
    Pending { index: usize, bytes: usize },
    Flush { pending: bool, empty: bool },
    AdmissionReady,
    AdmissionExhausted,
    AdmissionSaturated,
}
