use crate::driver::schedule::ready::node::topology;
use o3::depot::queue::links;

pub mod entry;
pub mod queue;
pub mod ready;
pub mod result;
mod sealed;

pub use sealed::pool::Pool;

type Ingress<'d> = topology::Slot<'d, links::Index>;
