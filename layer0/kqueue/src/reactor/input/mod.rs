pub use arm::Arm;
use dope_sys::{io::reactor::read, table::change};
pub(crate) use sealed::Key;
use sealed::Kind;

use crate::store::change::Id;

mod arm;
pub mod sealed;

type File<C> = Id<<<C as read::Context>::Slots as change::raw::Slots>::Physical>;
