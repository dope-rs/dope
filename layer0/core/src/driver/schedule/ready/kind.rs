use crate::driver::{
    route,
    schedule::ready::{self, Generation, state::Lane},
};

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::driver::schedule::ready) enum Kind {
    Free(Generation, ready::FreeIndex),
    Reserved(Generation),
    Dispatch(Generation, route::Token),
    Stream(Generation, ready::DynamicIndex),
    Node(Option<Lane>, Generation, ready::Record),
    Topology(Generation, ready::Link, u64),
    Retired(Generation),
}

impl Kind {
    pub(super) const fn generation(self) -> Generation {
        match self {
            Self::Free(epoch, _)
            | Self::Reserved(epoch)
            | Self::Dispatch(epoch, _)
            | Self::Stream(epoch, _)
            | Self::Node(_, epoch, _)
            | Self::Topology(epoch, ..)
            | Self::Retired(epoch) => epoch,
        }
    }
}
