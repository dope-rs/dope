pub mod cancel;
mod failure;
pub mod reactor;
mod record;
pub mod slots;
pub mod socket;

use dope_kqueue::Backend;
use dope_sys::{io::reactor::ready, table::Source};
pub use failure::Failure;
pub use record::Record;

use crate::common::slots::Slots;

type Poll = <Backend as ready::Source>::Poll<Slots, Failure>;
type Files = <Backend as Source>::Files<Slots>;
