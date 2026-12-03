mod cookies;
mod extent;
pub use extent::Extent;
pub mod fixture;
pub mod lookup;
pub mod refresh;
mod socket;
pub mod stream;

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
