use crate::driver::schedule::ready::task::{self, pool::RootId};

mod error;
mod index;
mod join;
mod pool;
mod state;

pub use error::Error;
pub use index::Index;
pub use join::Join;
pub use pool::Pool;
pub(in crate::executor::task) use state::Completed;

enum Tag {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootError {
    Invalid(task::Error),
    Changed { active: RootId, observed: RootId },
}
