mod error;
pub(crate) mod inserts;
mod mask;
pub(crate) mod plan;
pub(crate) use mask::Mask;

pub use error::Error;

pub(crate) const MAX: usize = 256;
