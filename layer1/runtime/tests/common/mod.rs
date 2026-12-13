pub mod civil;
pub mod fork;
pub mod process;
pub mod random;
pub mod runtime;
pub mod scenario;
pub mod turns;
pub mod work;

use dope_core::ring::{Engine, Spec};

type Reported = <Engine as Spec>::Reported;
