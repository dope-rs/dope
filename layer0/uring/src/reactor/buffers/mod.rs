pub mod cleanup;
pub mod probe;
mod selected;

pub(crate) const GROUP: u16 = 1;
pub(crate) const CANARY: u16 = 2;
pub use selected::Selected;

pub mod raw;
