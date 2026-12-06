//! Single-allocation generational storage without a dense iteration index.

pub(in crate::conn) use slot::Slot;

pub(in crate::conn) mod raw;
mod slot;
