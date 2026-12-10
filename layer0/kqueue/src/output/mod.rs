use crate::store::change::Id;
use dope_sys::{io::reactor::retry::Context, table::change};

mod data;
pub mod pending;
pub mod raw;
pub mod state;

pub use data::Data;
pub(crate) use data::Payload;

pub(crate) const ARM: u16 = libc::EV_ADD | libc::EV_CLEAR | libc::EV_ONESHOT;

type File<C> = Id<<<C as Context>::Slots as change::raw::Slots>::Physical>;
