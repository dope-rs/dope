//! Shared execution support for tests of dope-core and higher layers.

pub mod alloc;
pub mod fibers;
pub mod harness;
pub mod quic;
pub mod reclaim;

use dope_core::dope_sys::table::token::host;
use dope_core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
