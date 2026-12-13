//! Connection engine state transitions.

pub(in crate::client) mod close;
pub(in crate::client) mod fail;
pub(crate) mod opens;
pub(in crate::client) mod phase;
pub(crate) mod work;
