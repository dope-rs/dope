use std::mem;

use o3::alloc;

use crate::conn::stream::resident::slot::store::recv::map;
use crate::conn::wire::ingress::frames::record;
use crate::wire::ranges::Mask;

/// Bounded metadata storage shared by one serialized receive lane.
/// It never owns packet payloads; its exclusive borrow prevents reentrancy.
pub(in crate::conn) struct Scratch {
    pub(in crate::conn) records: record::Storage,
    pub(in crate::conn) buffers: Buffers,
}

pub(in crate::conn) struct Buffers {
    pub(in crate::conn) ranges: Mask,
    pub(in crate::conn) crypto: record::Scratch,
    pub(in crate::conn) streams: map::Storage,
}

impl Scratch {
    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Error> {
        Ok(Self {
            records: record::Storage::try_new()?,
            buffers: Buffers {
                ranges: Mask::try_new()?,
                crypto: record::Scratch::try_new()?,
                streams: map::Storage::try_new()?,
            },
        })
    }
}

const _: () = assert!(
    mem::size_of::<Scratch>()
        == std::mem::size_of::<record::Storage>()
            + std::mem::size_of::<Mask>()
            + std::mem::size_of::<record::Scratch>()
            + std::mem::size_of::<map::Storage>()
);
