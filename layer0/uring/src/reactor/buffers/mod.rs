pub mod cleanup;
pub mod probe;

pub(crate) const GROUP: u16 = 1;
pub(crate) const CANARY: u16 = 2;

mod sealed;
pub use sealed::{context::Context, producer::Producer};
