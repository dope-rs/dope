mod error;
pub(crate) mod inserts;
pub(crate) mod plan;
mod sealed;

pub use error::Error;

pub(crate) const MAX: usize = 256;
