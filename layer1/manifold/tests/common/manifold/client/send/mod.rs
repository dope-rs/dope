use {
    dope_core::dope_sys::io::socket::addr,
    dope_manifold::client::close::Reason,
    dope_net::link::egress::{Config, Credit},
    dope_test::harness::signals::LocalGateRef,
    o3::{alloc, mem::credit::fair},
    std::cell::Cell,
};

mod flight;
pub mod policy;
mod profile;
pub use profile::Profile;
pub(crate) mod reject;
pub(crate) mod requests;

pub use flight::Flight;

const BYTES: usize = 32 * 1024 * 1024;
pub const QUEUED: Config = Config::shared(Credit::fixed::<4, { BYTES as u32 }>());

fn record_close(first: &Cell<Option<Reason>>, closed: LocalGateRef<'_>, reason: &Reason) {
    if first.get().is_none() {
        first.set(Some(*reason));
    }
    closed.hit();
}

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
    Unassigned(usize),
    Pending { index: usize, bytes: usize },
    Flush { pending: bool, empty: bool },
    AdmissionReady,
    AdmissionExhausted,
    AdmissionSaturated,
}
