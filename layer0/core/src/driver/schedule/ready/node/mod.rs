use o3::mem::Lease;

pub mod binding;
mod error;
pub mod owner;
mod parent;
/// Fixed-capacity node roots and borrowed admission scopes.
pub mod pool;
/// Stable ready-topology ownership proofs.
pub mod topology;

pub use error::Error;
pub use parent::Parent;
/// Maximum node-to-parent edges followed by one wake.
pub const MAX_WAKE_HOPS: usize = 16;

/// A reusable credit stays out of its pool until the lease is dropped.
#[must_use = "retired node capacity must not be reused"]
pub enum Reclaim<'a, 'd, const N: usize> {
    Reusable(Lease<pool::Credit<'a, 'd, N>>),
    Retired,
}
