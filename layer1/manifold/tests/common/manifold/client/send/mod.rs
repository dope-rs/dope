use dope_manifold::client::close::Reason;
use dope_manifold::network::connection::egress;
use o3::buffer::storage::Shared;

mod flight;
pub mod lane;
pub mod policy;
pub mod profile;
pub mod reject;
pub mod requests;
pub mod wait;

pub use flight::Flight;

#[derive(Debug)]
pub enum Error {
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

pub fn load(bytes: &[u8]) -> egress::NonEmpty<Shared> {
    let value = Shared::try_copy(bytes).expect("shared request payload");
    egress::NonEmpty::try_new(value)
        .ok().expect("nonempty request payload")
}
