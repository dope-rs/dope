//! Runtime-scoped client capabilities issued by an exact provider.

mod bound;
mod context;
pub mod provider;

pub use bound::Bound;
pub use context::Context;
pub use provider::{Pair, Provider};
