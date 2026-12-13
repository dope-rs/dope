use crate::driver::schedule::ready::node::{self, pool::RootId};

mod error;
mod join;
mod pool;

pub use error::Error;
pub use join::Join;
pub use pool::Pool;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootError {
    Invalid(node::Error),
    Changed { active: RootId, observed: RootId },
}
