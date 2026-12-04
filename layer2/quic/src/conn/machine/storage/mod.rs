//! Demand-backed connection journal storage with stable generational identity.

pub(in crate::conn) use plan::Plan;

pub(in crate::conn) mod compact;
mod plan;
