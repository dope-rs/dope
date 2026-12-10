pub mod cancel;
mod failure;
pub mod reactor;
mod record;
pub mod slots;
pub mod socket;

use dope_kqueue::{reactor::watch, store::table};
pub use failure::Failure;
pub use record::Record;

use crate::common::slots::Slots;

type Poll = watch::Poll<Slots, Failure>;
type Files = table::Files<Slots>;
