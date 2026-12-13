pub mod message;
pub(crate) use message::{Capacity, Length, Output};
mod queue;
mod sealed;

pub(crate) use queue::Queue;
pub(crate) use sealed::State;
pub use sealed::head::Head;
