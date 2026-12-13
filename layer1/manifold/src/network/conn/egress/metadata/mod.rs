pub mod arena;
pub mod batch;
pub(crate) mod pool;
mod sealed;

pub use sealed::queue::Queue;

pub struct Local;
