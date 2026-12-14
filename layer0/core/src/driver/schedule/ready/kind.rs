use crate::driver::{
    route,
    schedule::ready::{self, Generation, state::Lane},
};

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::driver::schedule::ready) enum Kind {
    Free(Generation, ready::FreeIndex),
    Inactive,
    Dispatch(Generation, route::Token),
    Stream(Generation, ready::DynamicIndex),
    Node(Option<Lane>, Generation, ready::Record),
    Topology(Generation, ready::Link, u64),
}
