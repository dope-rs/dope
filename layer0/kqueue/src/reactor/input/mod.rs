pub(crate) use arm::Arm;
use dope_sys::{io::reactor::read, table::change};
use sealed::Kind;
pub(crate) use sealed::{Key, Poll, Slot};

use crate::store::change::Id;

mod arm;
mod sealed;

type File<C> = Id<<<C as read::Context>::Slots as change::raw::Slots>::Physical>;
