use crate::store::change::Id;
use dope_sys::{io::reactor::retry::Context, table::change};

mod data;
mod pending;
mod retry;
mod state;

pub(crate) use data::{Data, Payload};
use pending::Record;
pub(crate) use pending::{Kind, Pending};
pub(crate) use retry::Retry;
pub(crate) use state::State;

pub(crate) const ARM: u16 = libc::EV_ADD | libc::EV_CLEAR | libc::EV_ONESHOT;

type File<C> = Id<<<C as Context>::Slots as change::raw::Slots>::Physical>;
