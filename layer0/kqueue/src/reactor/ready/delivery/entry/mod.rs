mod context;
mod create;

pub use context::Context;
pub use create::Create;

use crate::{reactor::ready::Slots, table};

type Owned<C> = <Slots<C> as table::Slots>::Owned;
