dope_fiber::probe!(dope_fiber);

mod cookies;
mod extent;
pub use extent::Extent;
pub mod fixture;
pub mod lookup;
pub mod refresh;
mod socket;
pub mod stream;

use dope::core::ring::{Engine, Spec};

type Reported = <Engine as Spec>::Reported;
