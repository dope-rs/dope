mod cipher;
pub mod error;
pub mod op;
mod plain;
pub(crate) mod raw;
mod sealed;
pub mod sha256;

pub trait KeyOperation: op::Boundary {}
impl KeyOperation for op::Open {}
impl KeyOperation for op::Seal {}

pub(crate) use plain::Plain;
pub(in crate::security) use sealed::digests::Context;
pub(crate) use sealed::keys::Generation;
pub use sealed::keys::{Key, Opened};
