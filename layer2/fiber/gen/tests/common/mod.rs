pub mod fibers;
pub mod macros;
pub mod native;
pub mod owners;
pub mod poll;

use engine::core::ring::{Engine, Spec};

type Reported = <Engine as Spec>::Reported;
