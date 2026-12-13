use crate::store::change::Id;
use crate::{reactor::retry::Context, table::change};

pub mod pending;
mod retry;
pub mod state;

pub use retry::Retry;

pub(crate) const ARM: u16 = libc::EV_ADD | libc::EV_CLEAR | libc::EV_ONESHOT;

type File<C> = Id<<<C as Context>::Slots as change::Slots>::Physical>;
