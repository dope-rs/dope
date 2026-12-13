pub mod binding;
mod error;
pub mod owner;
mod parent;
pub mod pool;
/// Stable ready-topology ownership proofs.
pub mod topology;

pub use error::Error;
pub use parent::Parent;
/// Maximum node-to-parent edges followed by one wake.
pub const MAX_WAKE_HOPS: usize = 16;
