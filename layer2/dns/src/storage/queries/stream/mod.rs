use std::mem;

use dope::net::link::egress::data;
use o3::buffer::{self, storage::inline};

use crate::wire::{frames, tx::Id};

mod lease;
mod live;

pub(in crate::storage::queries) use lease::Lease;
pub(in crate::storage::queries) use live::Live;

pub(crate) enum Submission {
    Committed,
    Deferred,
    Rejected,
}

const _: () = assert!(mem::size_of::<Submission>() == 1);

pub(crate) struct Frame {
    output: inline::Bytes<{ frames::MAX_STREAM_FRAME_BYTES }, u16>,
    id: Id,
}

impl Frame {
    pub(in crate::storage::queries) const fn new(
        output: inline::Bytes<{ frames::MAX_STREAM_FRAME_BYTES }, u16>,
        id: Id,
    ) -> Self {
        Self { output, id }
    }

    pub(crate) const fn cancel(&self) -> Id {
        self.id
    }
}

impl AsRef<[u8]> for Frame {
    fn as_ref(&self) -> &[u8] {
        self.output.as_ref()
    }
}

impl buffer::Residency for Frame {
    fn resident(&self) -> usize {
        buffer::Residency::resident(&self.output)
    }
}

// SAFETY: shared access preserves the inline output's initialized slice and
// allocation charge; the transaction ID neither changes nor contributes bytes.
unsafe impl<'d> data::raw::Contiguous<'d> for Frame {}

const _: () = assert!(
    mem::size_of::<Frame>()
        == mem::size_of::<inline::Bytes<{ frames::MAX_STREAM_FRAME_BYTES }, u16>>()
            + mem::size_of::<Id>()
);
