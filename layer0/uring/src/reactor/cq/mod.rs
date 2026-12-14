use crate::reactor::ring;
use dope_sys::ring::cqe;

type Setup = ring::ffi::Mapped<*const cqe::Cqe<()>>;

pub mod message;
pub(crate) use message::{Capacity, Length, Output};
mod queue;
mod sealed;

pub(crate) use queue::Queue;
pub(crate) use sealed::State;
pub use sealed::head::Head;
