pub mod error;
mod key;
pub mod op;
mod opened;
mod plain;
pub(crate) mod raw;
pub mod sha256;

pub trait KeyOperation: op::Boundary {}
impl KeyOperation for op::Open {}
impl KeyOperation for op::Seal {}

pub(crate) use key::Generation;
pub use key::Key;
pub use opened::Opened;
pub(crate) use plain::Plain;
