use std::mem;

use o3::buffer::storage::inline;

use crate::{
    Frame,
    wire::{Id, frames},
};

mod lease;
mod live;

pub(in crate::storage::queries) use lease::Lease;
pub(in crate::storage::queries) use live::Live;

const _: () = assert!(
    mem::size_of::<Frame>()
        == mem::size_of::<inline::Bytes<{ frames::MAX_STREAM_FRAME_BYTES }, u16>>()
            + mem::size_of::<Id>()
);
