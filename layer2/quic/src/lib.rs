pub mod client;
pub mod conn;
pub mod errors;
pub mod proto;
pub mod runtime;
pub mod security;
#[doc(hidden)]
pub mod stream;
pub mod wire;

pub use aws_lc_rs;
pub use dope_tls;
pub use dope_tls::config;
pub use rustls;

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
