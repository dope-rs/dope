//! Shared execution support for tests of dope-core and higher layers.

pub mod alloc;
pub mod dst;
pub mod harness;
pub mod quic;
pub mod reclaim;
pub mod setup;
pub mod turn;

use dope_core::ring::{Engine, Spec};

type Reported = <Engine as Spec>::Reported;
