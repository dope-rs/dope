//! Process configuration failures.

use std::mem;

use dope_core::platform::affinity;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
/// Invalid process topology.
pub enum Error {
    Empty,
    DuplicateCpu(affinity::Cpu),
}

const _: () = {
    assert!(!mem::needs_drop::<Error>());
    assert!(mem::size_of::<Error>() == mem::size_of::<affinity::Cpu>() + mem::align_of::<Error>());
};
