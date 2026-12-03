pub mod cancel;
pub mod event;
pub mod reactor;
mod failure;
pub mod slots;
pub mod socket;

use dope_kqueue::Backend;
use dope_sys::{io::reactor::ready, table::Source};
pub use failure::Failure;

use crate::common::slots::Slots;

type Poll = <Backend as ready::Source>::Poll<Slots, Failure>;
type Files = <Backend as Source>::Files<Slots>;

