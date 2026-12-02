//! Connection engine state transitions.

pub(in crate::client) mod close;
pub(in crate::client) mod connect;
pub(in crate::client) mod dial;
pub(in crate::client) mod fail;
pub(crate) mod opens;
pub(in crate::client) mod phase;
